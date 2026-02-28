#!/usr/bin/env python3
"""
Polymarket HFT Bot — BTC Prediction Latency Arbitrage

Monitors external BTC price predictions (15-minute forecasts) and detects
discrepancies against Polymarket contract prices. When the spread exceeds
the configurable threshold (default 0.3%), the bot executes trades within
a 100ms window before the market adjusts.

Usage:
    1. Copy config.yaml.example -> config.yaml and fill in API keys.
    2. pip install -r requirements.txt
    3. python polymarket_hft_bot.py
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import os
import signal
import statistics
import sys
import time
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum, auto
from typing import Any, Dict, List, Optional, Tuple

import aiohttp
import yaml

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

LOG_FMT = "%(asctime)s.%(msecs)03d | %(levelname)-8s | %(name)-28s | %(message)s"
LOG_DATE = "%Y-%m-%d %H:%M:%S"

logging.basicConfig(level=logging.INFO, format=LOG_FMT, datefmt=LOG_DATE)
logger = logging.getLogger("hft_bot")


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class RiskConfig:
    max_position_pct: float = 0.005       # 0.5% of capital per trade
    daily_loss_limit_pct: float = 0.02    # 2% daily drawdown limit
    max_open_positions: int = 50
    sideways_scale: float = 0.4           # scale factor in sideways markets
    trend_scale: float = 1.0              # scale factor in trending markets
    min_spread_threshold: float = 0.003   # 0.3% minimum spread to trigger
    max_spread_threshold: float = 0.05    # 5% — ignore outlier spreads
    cooldown_after_loss_s: float = 5.0    # seconds to pause after a loss


@dataclass
class ExecutionConfig:
    max_latency_ms: float = 100.0         # detection-to-trade ceiling
    order_timeout_s: float = 2.0
    max_orders_per_second: int = 1000
    retry_attempts: int = 2
    retry_delay_ms: float = 10.0


@dataclass
class BotConfig:
    # Polymarket
    polymarket_api_url: str = "https://clob.polymarket.com"
    polymarket_ws_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    polymarket_api_key: str = ""
    polymarket_api_secret: str = ""
    polymarket_passphrase: str = ""

    # External prediction sources
    tradingview_api_key: str = ""
    cryptoquant_api_key: str = ""
    coinglass_api_key: str = ""

    # BTC prediction market condition IDs on Polymarket
    btc_condition_ids: List[str] = field(default_factory=list)

    # Sub-configs
    risk: RiskConfig = field(default_factory=RiskConfig)
    execution: ExecutionConfig = field(default_factory=ExecutionConfig)

    # General
    capital_usd: float = 10_000.0
    log_level: str = "INFO"
    dry_run: bool = True  # safety default


def load_config(path: str = "config.yaml") -> BotConfig:
    """Load configuration from YAML file, falling back to defaults."""
    cfg = BotConfig()
    if not os.path.exists(path):
        logger.warning("Config file %s not found — using defaults (dry-run mode).", path)
        return cfg

    with open(path, "r") as fh:
        raw: Dict[str, Any] = yaml.safe_load(fh) or {}

    # Top-level scalars
    for key in (
        "polymarket_api_url", "polymarket_ws_url",
        "polymarket_api_key", "polymarket_api_secret", "polymarket_passphrase",
        "tradingview_api_key", "cryptoquant_api_key", "coinglass_api_key",
        "capital_usd", "log_level", "dry_run",
    ):
        if key in raw:
            setattr(cfg, key, raw[key])

    if "btc_condition_ids" in raw:
        cfg.btc_condition_ids = list(raw["btc_condition_ids"])

    # Risk sub-config
    if "risk" in raw and isinstance(raw["risk"], dict):
        for k, v in raw["risk"].items():
            if hasattr(cfg.risk, k):
                setattr(cfg.risk, k, v)

    # Execution sub-config
    if "execution" in raw and isinstance(raw["execution"], dict):
        for k, v in raw["execution"].items():
            if hasattr(cfg.execution, k):
                setattr(cfg.execution, k, v)

    return cfg


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

class Side(Enum):
    BUY = auto()
    SELL = auto()


class MarketRegime(Enum):
    TRENDING_UP = auto()
    TRENDING_DOWN = auto()
    SIDEWAYS = auto()


@dataclass
class PricePrediction:
    source: str
    predicted_price: float      # 15-min BTC forecast
    confidence: float           # 0.0 – 1.0
    timestamp_ns: int           # nanosecond-precision timestamp
    direction: Optional[str] = None  # "up" / "down" / "flat"


@dataclass
class ContractSnapshot:
    condition_id: str
    token_id: str
    best_bid: float
    best_ask: float
    mid_price: float
    timestamp_ns: int


@dataclass
class TradeSignal:
    condition_id: str
    token_id: str
    side: Side
    edge_pct: float            # detected spread
    size_usd: float
    prediction: PricePrediction
    contract: ContractSnapshot
    created_ns: int


@dataclass
class OrderResult:
    order_id: str
    success: bool
    fill_price: Optional[float] = None
    filled_size: Optional[float] = None
    latency_ms: float = 0.0
    error: Optional[str] = None


@dataclass
class PositionTracker:
    open_positions: int = 0
    daily_pnl: float = 0.0
    daily_trades: int = 0
    daily_wins: int = 0
    daily_losses: int = 0
    total_volume: float = 0.0
    last_loss_ts: float = 0.0
    pnl_history: deque = field(default_factory=lambda: deque(maxlen=10_000))

    def record_trade(self, pnl: float) -> None:
        self.daily_pnl += pnl
        self.daily_trades += 1
        self.pnl_history.append(pnl)
        if pnl >= 0:
            self.daily_wins += 1
        else:
            self.daily_losses += 1
            self.last_loss_ts = time.time()

    def win_rate(self) -> float:
        if self.daily_trades == 0:
            return 0.0
        return self.daily_wins / self.daily_trades

    def reset_daily(self) -> None:
        self.daily_pnl = 0.0
        self.daily_trades = 0
        self.daily_wins = 0
        self.daily_losses = 0
        self.total_volume = 0.0


# ---------------------------------------------------------------------------
# Prediction sources
# ---------------------------------------------------------------------------

class PredictionSource(ABC):
    """Base class for external BTC price prediction providers."""

    def __init__(self, name: str, api_key: str):
        self.name = name
        self.api_key = api_key
        self.logger = logging.getLogger(f"source.{name}")
        self._session: Optional[aiohttp.ClientSession] = None

    async def ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=5)
            )
        return self._session

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    @abstractmethod
    async def fetch_prediction(self) -> Optional[PricePrediction]:
        ...


class TradingViewSource(PredictionSource):
    """
    Fetches BTC technical-analysis based prediction from TradingView's
    unofficial API.  Replace the URL / parsing when you have an official
    data feed.
    """

    BASE_URL = "https://scanner.tradingview.com/crypto/scan"

    def __init__(self, api_key: str):
        super().__init__("tradingview", api_key)

    async def fetch_prediction(self) -> Optional[PricePrediction]:
        session = await self.ensure_session()
        payload = {
            "symbols": {"tickers": ["BINANCE:BTCUSDT"]},
            "columns": [
                "close", "Recommend.All", "Recommend.MA", "Recommend.Other",
                "RSI", "Mom", "MACD.macd", "BB.upper", "BB.lower",
            ],
        }
        try:
            async with session.post(self.BASE_URL, json=payload) as resp:
                if resp.status != 200:
                    self.logger.warning("TradingView returned %d", resp.status)
                    return None
                data = await resp.json()
                row = data.get("data", [{}])[0].get("d", [])
                if len(row) < 6:
                    return None

                current_price = float(row[0])
                recommendation = float(row[1])  # -1 … +1
                momentum = float(row[5])

                # Naive 15-min price projection from momentum + recommendation
                projected_change_pct = recommendation * 0.002 + (
                    momentum / current_price
                ) * 0.5
                predicted_price = current_price * (1 + projected_change_pct)

                direction = "up" if projected_change_pct > 0 else (
                    "down" if projected_change_pct < 0 else "flat"
                )

                return PricePrediction(
                    source=self.name,
                    predicted_price=predicted_price,
                    confidence=min(abs(recommendation), 1.0),
                    timestamp_ns=time.time_ns(),
                    direction=direction,
                )
        except Exception as exc:
            self.logger.error("TradingView fetch failed: %s", exc)
            return None


class CryptoQuantSource(PredictionSource):
    """
    Uses CryptoQuant on-chain metrics (exchange netflow, miner reserves)
    to derive a short-term BTC price prediction.
    """

    BASE_URL = "https://api.cryptoquant.com/v1"

    def __init__(self, api_key: str):
        super().__init__("cryptoquant", api_key)

    async def fetch_prediction(self) -> Optional[PricePrediction]:
        session = await self.ensure_session()
        headers = {"Authorization": f"Bearer {self.api_key}"}
        try:
            # Fetch exchange netflow
            url = f"{self.BASE_URL}/btc/exchange-flows/netflow?window=hour&limit=4"
            async with session.get(url, headers=headers) as resp:
                if resp.status != 200:
                    self.logger.warning("CryptoQuant returned %d", resp.status)
                    return None
                data = await resp.json()
                netflows = [
                    float(p["netflow"])
                    for p in data.get("result", {}).get("data", [])
                ]
                if not netflows:
                    return None

            # Fetch current BTC price
            url_price = f"{self.BASE_URL}/btc/market-data/price-usd?window=hour&limit=1"
            async with session.get(url_price, headers=headers) as resp2:
                if resp2.status != 200:
                    return None
                price_data = await resp2.json()
                current_price = float(
                    price_data["result"]["data"][0]["price_usd"]
                )

            avg_netflow = statistics.mean(netflows)
            # Negative netflow → bullish (coins leaving exchanges)
            direction_signal = -avg_netflow / (abs(avg_netflow) + 1e-9)
            projected_change = direction_signal * 0.001
            predicted_price = current_price * (1 + projected_change)
            confidence = min(abs(direction_signal), 1.0) * 0.7

            direction = "up" if projected_change > 0 else (
                "down" if projected_change < 0 else "flat"
            )
            return PricePrediction(
                source=self.name,
                predicted_price=predicted_price,
                confidence=confidence,
                timestamp_ns=time.time_ns(),
                direction=direction,
            )
        except Exception as exc:
            self.logger.error("CryptoQuant fetch failed: %s", exc)
            return None


class CoinglassSource(PredictionSource):
    """
    Leverages Coinglass funding-rate and open-interest data to infer
    short-term BTC directional bias.
    """

    BASE_URL = "https://open-api.coinglass.com/public/v2"

    def __init__(self, api_key: str):
        super().__init__("coinglass", api_key)

    async def fetch_prediction(self) -> Optional[PricePrediction]:
        session = await self.ensure_session()
        headers = {"coinglassSecret": self.api_key}
        try:
            # Funding rate
            url_fr = f"{self.BASE_URL}/funding?symbol=BTC&time_type=h4"
            async with session.get(url_fr, headers=headers) as resp:
                if resp.status != 200:
                    self.logger.warning("Coinglass returned %d", resp.status)
                    return None
                data = await resp.json()
                rates = data.get("data", [])
                if not rates:
                    return None
                avg_rate = statistics.mean(
                    float(r.get("rate", 0)) for r in rates[:5]
                )

            # Open interest
            url_oi = f"{self.BASE_URL}/open_interest?symbol=BTC&time_type=h4"
            async with session.get(url_oi, headers=headers) as resp2:
                if resp2.status != 200:
                    return None
                oi_data = await resp2.json()
                oi_list = oi_data.get("data", [])
                if not oi_list:
                    return None
                latest_oi = float(oi_list[0].get("openInterest", 0))

            # High positive funding + high OI → overheated longs → bearish
            signal = -avg_rate * 100
            # Use a rough current price from OI-weighted estimation
            current_price = latest_oi / 1e6 if latest_oi > 0 else 60_000
            projected_change = signal * 0.001
            predicted_price = current_price * (1 + projected_change)
            confidence = min(abs(signal), 1.0) * 0.6

            direction = "up" if projected_change > 0 else (
                "down" if projected_change < 0 else "flat"
            )
            return PricePrediction(
                source=self.name,
                predicted_price=predicted_price,
                confidence=confidence,
                timestamp_ns=time.time_ns(),
                direction=direction,
            )
        except Exception as exc:
            self.logger.error("Coinglass fetch failed: %s", exc)
            return None


# ---------------------------------------------------------------------------
# Prediction aggregator
# ---------------------------------------------------------------------------

class PredictionAggregator:
    """
    Collects predictions from all sources and produces a single
    confidence-weighted forecast.
    """

    def __init__(self, sources: List[PredictionSource]):
        self.sources = sources
        self.logger = logging.getLogger("aggregator")
        self._latest: Dict[str, PricePrediction] = {}

    async def poll_all(self) -> Optional[PricePrediction]:
        tasks = [src.fetch_prediction() for src in self.sources]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        predictions: List[PricePrediction] = []
        for src, result in zip(self.sources, results):
            if isinstance(result, Exception):
                self.logger.warning("Source %s raised: %s", src.name, result)
                continue
            if result is not None:
                self._latest[src.name] = result
                predictions.append(result)

        if not predictions:
            return None

        # Confidence-weighted average
        total_conf = sum(p.confidence for p in predictions)
        if total_conf == 0:
            return None

        weighted_price = sum(
            p.predicted_price * p.confidence for p in predictions
        ) / total_conf
        avg_confidence = total_conf / len(predictions)

        # Majority vote direction
        ups = sum(1 for p in predictions if p.direction == "up")
        downs = sum(1 for p in predictions if p.direction == "down")
        if ups > downs:
            direction = "up"
        elif downs > ups:
            direction = "down"
        else:
            direction = "flat"

        aggregated = PricePrediction(
            source="aggregated",
            predicted_price=weighted_price,
            confidence=avg_confidence,
            timestamp_ns=time.time_ns(),
            direction=direction,
        )
        self.logger.debug(
            "Aggregated prediction: $%.2f (conf=%.3f, dir=%s) from %d sources",
            weighted_price, avg_confidence, direction, len(predictions),
        )
        return aggregated

    async def close(self) -> None:
        for src in self.sources:
            await src.close()


# ---------------------------------------------------------------------------
# Market regime detector
# ---------------------------------------------------------------------------

class RegimeDetector:
    """Detects whether BTC is trending or in a sideways range."""

    def __init__(self, window: int = 30):
        self._prices: deque = deque(maxlen=window)
        self.regime = MarketRegime.SIDEWAYS

    def update(self, price: float) -> MarketRegime:
        self._prices.append(price)
        if len(self._prices) < 10:
            return MarketRegime.SIDEWAYS

        prices = list(self._prices)
        sma_short = statistics.mean(prices[-10:])
        sma_long = statistics.mean(prices)
        volatility = statistics.stdev(prices) / statistics.mean(prices)

        if volatility < 0.003:
            self.regime = MarketRegime.SIDEWAYS
        elif sma_short > sma_long * 1.001:
            self.regime = MarketRegime.TRENDING_UP
        elif sma_short < sma_long * 0.999:
            self.regime = MarketRegime.TRENDING_DOWN
        else:
            self.regime = MarketRegime.SIDEWAYS

        return self.regime


# ---------------------------------------------------------------------------
# Polymarket client
# ---------------------------------------------------------------------------

class PolymarketClient:
    """Async client for the Polymarket CLOB API + WebSocket feed."""

    def __init__(self, cfg: BotConfig):
        self.cfg = cfg
        self.logger = logging.getLogger("polymarket")
        self._http: Optional[aiohttp.ClientSession] = None
        self._ws: Optional[aiohttp.ClientWebSocketResponse] = None
        self._contracts: Dict[str, ContractSnapshot] = {}
        self._ws_connected = False

    # ---- Authentication helpers -------------------------------------------

    def _auth_headers(self, method: str, path: str, body: str = "") -> Dict[str, str]:
        timestamp = str(int(time.time()))
        message = timestamp + method.upper() + path + body
        signature = hmac.new(
            self.cfg.polymarket_api_secret.encode(),
            message.encode(),
            hashlib.sha256,
        ).hexdigest()
        return {
            "POLY_API_KEY": self.cfg.polymarket_api_key,
            "POLY_SIGNATURE": signature,
            "POLY_TIMESTAMP": timestamp,
            "POLY_PASSPHRASE": self.cfg.polymarket_passphrase,
            "Content-Type": "application/json",
        }

    # ---- HTTP session -----------------------------------------------------

    async def _ensure_http(self) -> aiohttp.ClientSession:
        if self._http is None or self._http.closed:
            self._http = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(
                    total=self.cfg.execution.order_timeout_s
                )
            )
        return self._http

    # ---- WebSocket --------------------------------------------------------

    async def connect_ws(self, condition_ids: List[str]) -> None:
        session = await self._ensure_http()
        try:
            self._ws = await session.ws_connect(self.cfg.polymarket_ws_url)
            # Subscribe to orderbook channels
            subscribe_msg = {
                "type": "subscribe",
                "channel": "orderbook",
                "assets": condition_ids,
            }
            await self._ws.send_json(subscribe_msg)
            self._ws_connected = True
            self.logger.info(
                "WebSocket connected — subscribed to %d markets", len(condition_ids)
            )
        except Exception as exc:
            self.logger.error("WebSocket connection failed: %s", exc)
            self._ws_connected = False

    async def read_ws(self) -> Optional[Dict[str, Any]]:
        if not self._ws or self._ws.closed:
            return None
        try:
            msg = await asyncio.wait_for(self._ws.receive(), timeout=1.0)
            if msg.type == aiohttp.WSMsgType.TEXT:
                return json.loads(msg.data)
            if msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                self._ws_connected = False
                self.logger.warning("WebSocket closed/errored.")
        except asyncio.TimeoutError:
            pass
        except Exception as exc:
            self.logger.error("WebSocket read error: %s", exc)
        return None

    def update_contract(self, data: Dict[str, Any]) -> Optional[ContractSnapshot]:
        """Parse a WS orderbook update into a ContractSnapshot."""
        try:
            asset_id = data.get("asset_id", data.get("condition_id", ""))
            bids = data.get("bids", [])
            asks = data.get("asks", [])
            if not bids or not asks:
                return None

            best_bid = float(bids[0]["price"])
            best_ask = float(asks[0]["price"])
            mid = (best_bid + best_ask) / 2.0

            snap = ContractSnapshot(
                condition_id=asset_id,
                token_id=data.get("token_id", asset_id),
                best_bid=best_bid,
                best_ask=best_ask,
                mid_price=mid,
                timestamp_ns=time.time_ns(),
            )
            self._contracts[asset_id] = snap
            return snap
        except (KeyError, IndexError, ValueError) as exc:
            self.logger.debug("Skipping malformed orderbook update: %s", exc)
            return None

    def get_contract(self, condition_id: str) -> Optional[ContractSnapshot]:
        return self._contracts.get(condition_id)

    # ---- REST order placement ---------------------------------------------

    async def place_order(
        self,
        token_id: str,
        side: Side,
        price: float,
        size: float,
    ) -> OrderResult:
        t0 = time.time_ns()
        path = "/order"
        body_dict = {
            "tokenID": token_id,
            "side": "BUY" if side == Side.BUY else "SELL",
            "price": str(round(price, 4)),
            "size": str(round(size, 4)),
            "type": "GTC",
        }
        body_str = json.dumps(body_dict, separators=(",", ":"))
        headers = self._auth_headers("POST", path, body_str)
        url = self.cfg.polymarket_api_url + path

        if self.cfg.dry_run:
            latency_ms = (time.time_ns() - t0) / 1e6
            self.logger.info(
                "[DRY-RUN] Order %s %s @ %.4f  size=%.4f  (%.1fms)",
                side.name, token_id[:12], price, size, latency_ms,
            )
            return OrderResult(
                order_id="dry-run",
                success=True,
                fill_price=price,
                filled_size=size,
                latency_ms=latency_ms,
            )

        session = await self._ensure_http()
        for attempt in range(1, self.cfg.execution.retry_attempts + 1):
            try:
                async with session.post(url, headers=headers, data=body_str) as resp:
                    latency_ms = (time.time_ns() - t0) / 1e6
                    if resp.status in (200, 201):
                        result = await resp.json()
                        return OrderResult(
                            order_id=result.get("orderID", "unknown"),
                            success=True,
                            fill_price=float(result.get("price", price)),
                            filled_size=float(result.get("size", size)),
                            latency_ms=latency_ms,
                        )
                    else:
                        error_text = await resp.text()
                        self.logger.warning(
                            "Order attempt %d failed (%d): %s",
                            attempt, resp.status, error_text,
                        )
            except Exception as exc:
                latency_ms = (time.time_ns() - t0) / 1e6
                self.logger.warning(
                    "Order attempt %d exception: %s (%.1fms)",
                    attempt, exc, latency_ms,
                )

            if attempt < self.cfg.execution.retry_attempts:
                await asyncio.sleep(self.cfg.execution.retry_delay_ms / 1000)

        return OrderResult(
            order_id="",
            success=False,
            latency_ms=(time.time_ns() - t0) / 1e6,
            error="All order attempts failed",
        )

    # ---- Fetch orderbook snapshot via REST (bootstrap) --------------------

    async def fetch_orderbook(self, condition_id: str) -> Optional[ContractSnapshot]:
        session = await self._ensure_http()
        path = f"/book?token_id={condition_id}"
        headers = self._auth_headers("GET", path)
        url = self.cfg.polymarket_api_url + path
        try:
            async with session.get(url, headers=headers) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                return self.update_contract(data)
        except Exception as exc:
            self.logger.error("Orderbook fetch failed: %s", exc)
            return None

    # ---- Cleanup ----------------------------------------------------------

    async def close(self) -> None:
        if self._ws and not self._ws.closed:
            await self._ws.close()
        if self._http and not self._http.closed:
            await self._http.close()


# ---------------------------------------------------------------------------
# Signal generator
# ---------------------------------------------------------------------------

class SignalGenerator:
    """
    Compares aggregated predictions to Polymarket contract mid-prices and
    emits TradeSignals when the edge exceeds the configured threshold.
    """

    def __init__(self, cfg: BotConfig, regime_detector: RegimeDetector):
        self.cfg = cfg
        self.regime = regime_detector
        self.logger = logging.getLogger("signal_gen")

    def evaluate(
        self,
        prediction: PricePrediction,
        contract: ContractSnapshot,
    ) -> Optional[TradeSignal]:
        # Map the predicted BTC price change to an implied contract fair value.
        # Polymarket BTC contracts are typically priced 0–1 representing
        # the probability that BTC exceeds a strike.  A higher predicted
        # price should push the contract value up.

        # We treat the contract mid-price as the market's implied probability
        # and the prediction's direction + magnitude as our model probability.
        implied_market = contract.mid_price
        if implied_market <= 0:
            return None

        # Derive our model fair value from direction + confidence
        if prediction.direction == "up":
            model_fair = implied_market * (1 + prediction.confidence * 0.01)
        elif prediction.direction == "down":
            model_fair = implied_market * (1 - prediction.confidence * 0.01)
        else:
            return None  # flat → no trade

        edge = (model_fair - implied_market) / implied_market

        # Check thresholds
        if abs(edge) < self.cfg.risk.min_spread_threshold:
            return None
        if abs(edge) > self.cfg.risk.max_spread_threshold:
            self.logger.debug("Edge %.4f exceeds max threshold — skipping.", edge)
            return None

        # Direction
        side = Side.BUY if edge > 0 else Side.SELL

        # Position sizing — regime-adjusted
        regime = self.regime.regime
        if regime == MarketRegime.SIDEWAYS:
            scale = self.cfg.risk.sideways_scale
        else:
            scale = self.cfg.risk.trend_scale

        base_size = self.cfg.capital_usd * self.cfg.risk.max_position_pct
        size_usd = base_size * scale * prediction.confidence

        signal = TradeSignal(
            condition_id=contract.condition_id,
            token_id=contract.token_id,
            side=side,
            edge_pct=edge,
            size_usd=size_usd,
            prediction=prediction,
            contract=contract,
            created_ns=time.time_ns(),
        )
        self.logger.info(
            "Signal: %s %s | edge=%.4f%% | size=$%.2f | regime=%s",
            side.name, contract.condition_id[:12],
            edge * 100, size_usd, regime.name,
        )
        return signal


# ---------------------------------------------------------------------------
# Execution engine
# ---------------------------------------------------------------------------

class ExecutionEngine:
    """
    Receives trade signals, enforces risk limits, and routes orders to
    the Polymarket CLOB with sub-100ms latency targets.
    """

    def __init__(
        self,
        cfg: BotConfig,
        client: PolymarketClient,
        tracker: PositionTracker,
    ):
        self.cfg = cfg
        self.client = client
        self.tracker = tracker
        self.logger = logging.getLogger("execution")
        self._order_timestamps: deque = deque(maxlen=2000)

    def _rate_ok(self) -> bool:
        """Check that we haven't exceeded max_orders_per_second."""
        now = time.time()
        while self._order_timestamps and (now - self._order_timestamps[0]) > 1.0:
            self._order_timestamps.popleft()
        return len(self._order_timestamps) < self.cfg.execution.max_orders_per_second

    def _risk_ok(self, signal: TradeSignal) -> Tuple[bool, str]:
        """Pre-trade risk checks."""
        # Daily loss limit
        if self.tracker.daily_pnl < -(
            self.cfg.capital_usd * self.cfg.risk.daily_loss_limit_pct
        ):
            return False, "Daily loss limit reached"

        # Max open positions
        if self.tracker.open_positions >= self.cfg.risk.max_open_positions:
            return False, "Max open positions reached"

        # Post-loss cooldown
        elapsed = time.time() - self.tracker.last_loss_ts
        if elapsed < self.cfg.risk.cooldown_after_loss_s:
            return False, f"Cooling down ({elapsed:.1f}s since last loss)"

        # Rate limit
        if not self._rate_ok():
            return False, "Rate limit exceeded"

        return True, ""

    async def execute(self, signal: TradeSignal) -> Optional[OrderResult]:
        ok, reason = self._risk_ok(signal)
        if not ok:
            self.logger.warning("Risk block: %s", reason)
            return None

        # Determine limit price (use best bid/ask with tiny improvement)
        if signal.side == Side.BUY:
            limit_price = signal.contract.best_ask
        else:
            limit_price = signal.contract.best_bid

        if limit_price <= 0:
            return None

        size_contracts = signal.size_usd / limit_price

        self._order_timestamps.append(time.time())
        self.tracker.open_positions += 1

        result = await self.client.place_order(
            token_id=signal.token_id,
            side=signal.side,
            price=limit_price,
            size=size_contracts,
        )

        # Latency check
        if result.latency_ms > self.cfg.execution.max_latency_ms:
            self.logger.warning(
                "Latency %.1fms exceeded target %.1fms",
                result.latency_ms, self.cfg.execution.max_latency_ms,
            )

        # Simulated PnL (real PnL requires fill + exit tracking)
        if result.success:
            simulated_pnl = signal.size_usd * signal.edge_pct
            self.tracker.record_trade(simulated_pnl)
            self.tracker.total_volume += signal.size_usd
            self.logger.info(
                "Order %s filled | latency=%.1fms | edge=%.4f%% | pnl~$%.4f",
                result.order_id, result.latency_ms,
                signal.edge_pct * 100, simulated_pnl,
            )
        else:
            self.tracker.record_trade(-0.001)  # small penalty for failed order
            self.logger.warning("Order failed: %s", result.error)

        self.tracker.open_positions = max(0, self.tracker.open_positions - 1)
        return result


# ---------------------------------------------------------------------------
# Stats reporter
# ---------------------------------------------------------------------------

class StatsReporter:
    """Periodic console report of bot performance."""

    def __init__(self, tracker: PositionTracker, interval_s: float = 30.0):
        self.tracker = tracker
        self.interval = interval_s
        self.logger = logging.getLogger("stats")
        self._start = time.time()

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            await asyncio.sleep(self.interval)
            elapsed = time.time() - self._start
            wr = self.tracker.win_rate() * 100
            self.logger.info(
                "STATS | uptime=%.0fs | trades=%d | wins=%d | losses=%d | "
                "win_rate=%.1f%% | pnl=$%.4f | volume=$%.2f | open=%d",
                elapsed,
                self.tracker.daily_trades,
                self.tracker.daily_wins,
                self.tracker.daily_losses,
                wr,
                self.tracker.daily_pnl,
                self.tracker.total_volume,
                self.tracker.open_positions,
            )


# ---------------------------------------------------------------------------
# Main bot orchestrator
# ---------------------------------------------------------------------------

class HFTBot:
    """Top-level orchestrator that wires everything together."""

    def __init__(self, cfg: BotConfig):
        self.cfg = cfg
        self.logger = logging.getLogger("hft_bot")
        self._stop = asyncio.Event()

        # Components
        self.tracker = PositionTracker()
        self.regime = RegimeDetector()
        self.client = PolymarketClient(cfg)
        self.signal_gen = SignalGenerator(cfg, self.regime)
        self.executor = ExecutionEngine(cfg, self.client, self.tracker)
        self.stats = StatsReporter(self.tracker)

        # Prediction sources
        sources: List[PredictionSource] = []
        if cfg.tradingview_api_key:
            sources.append(TradingViewSource(cfg.tradingview_api_key))
        if cfg.cryptoquant_api_key:
            sources.append(CryptoQuantSource(cfg.cryptoquant_api_key))
        if cfg.coinglass_api_key:
            sources.append(CoinglassSource(cfg.coinglass_api_key))
        if not sources:
            # Fallback: still add TradingView (public endpoint, no key needed)
            sources.append(TradingViewSource(""))
        self.aggregator = PredictionAggregator(sources)

    # ---- WebSocket orderbook loop -----------------------------------------

    async def _ws_loop(self) -> None:
        """Continuously read WebSocket updates and refresh contract state."""
        while not self._stop.is_set():
            if not self.client._ws_connected:
                self.logger.info("Reconnecting WebSocket…")
                await self.client.connect_ws(self.cfg.btc_condition_ids)
                await asyncio.sleep(1)
                continue

            msg = await self.client.read_ws()
            if msg and msg.get("type") in ("book", "orderbook"):
                self.client.update_contract(msg)

    # ---- Prediction polling loop ------------------------------------------

    async def _prediction_loop(self) -> None:
        """Poll prediction sources and generate signals."""
        while not self._stop.is_set():
            prediction = await self.aggregator.poll_all()
            if prediction is None:
                await asyncio.sleep(0.5)
                continue

            # Update regime detector with predicted price
            self.regime.update(prediction.predicted_price)

            # Evaluate every tracked contract
            for cid in self.cfg.btc_condition_ids:
                contract = self.client.get_contract(cid)
                if contract is None:
                    continue

                signal = self.signal_gen.evaluate(prediction, contract)
                if signal is not None:
                    # Fire-and-forget execution to keep latency minimal
                    asyncio.create_task(self.executor.execute(signal))

            # Small sleep to avoid hammering sources (configurable)
            await asyncio.sleep(0.25)

    # ---- Bootstrap --------------------------------------------------------

    async def _bootstrap(self) -> None:
        """Fetch initial orderbook snapshots via REST before WS kicks in."""
        self.logger.info("Bootstrapping orderbook snapshots for %d markets…",
                         len(self.cfg.btc_condition_ids))
        tasks = [
            self.client.fetch_orderbook(cid)
            for cid in self.cfg.btc_condition_ids
        ]
        await asyncio.gather(*tasks, return_exceptions=True)
        self.logger.info("Bootstrap complete.")

    # ---- Daily reset ------------------------------------------------------

    async def _daily_reset_loop(self) -> None:
        """Reset daily stats at midnight UTC."""
        while not self._stop.is_set():
            now = datetime.now(timezone.utc)
            seconds_to_midnight = (
                ((24 - now.hour - 1) * 3600)
                + ((60 - now.minute - 1) * 60)
                + (60 - now.second)
            )
            await asyncio.sleep(max(seconds_to_midnight, 60))
            self.tracker.reset_daily()
            self.logger.info("Daily stats reset.")

    # ---- Lifecycle --------------------------------------------------------

    async def start(self) -> None:
        self.logger.info("=" * 60)
        self.logger.info("  Polymarket HFT Bot starting")
        self.logger.info("  Capital : $%.2f", self.cfg.capital_usd)
        self.logger.info("  Dry-run : %s", self.cfg.dry_run)
        self.logger.info("  Markets : %d", len(self.cfg.btc_condition_ids))
        self.logger.info("  Spread  : %.2f%% – %.2f%%",
                         self.cfg.risk.min_spread_threshold * 100,
                         self.cfg.risk.max_spread_threshold * 100)
        self.logger.info("=" * 60)

        if not self.cfg.btc_condition_ids:
            self.logger.error(
                "No btc_condition_ids configured.  Add Polymarket condition IDs "
                "to config.yaml."
            )
            return

        await self._bootstrap()
        await self.client.connect_ws(self.cfg.btc_condition_ids)

        tasks = [
            asyncio.create_task(self._ws_loop(), name="ws_loop"),
            asyncio.create_task(self._prediction_loop(), name="prediction_loop"),
            asyncio.create_task(self.stats.run(self._stop), name="stats"),
            asyncio.create_task(self._daily_reset_loop(), name="daily_reset"),
        ]

        # Graceful shutdown on SIGINT / SIGTERM
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, lambda: self._stop.set())

        self.logger.info("All loops running.  Press Ctrl+C to stop.")
        await self._stop.wait()

        self.logger.info("Shutting down…")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await self.aggregator.close()
        await self.client.close()

        self.logger.info(
            "Final stats | trades=%d | pnl=$%.4f | volume=$%.2f",
            self.tracker.daily_trades,
            self.tracker.daily_pnl,
            self.tracker.total_volume,
        )
        self.logger.info("Bot stopped.")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    config_path = sys.argv[1] if len(sys.argv) > 1 else "config.yaml"
    cfg = load_config(config_path)

    logging.getLogger().setLevel(getattr(logging, cfg.log_level.upper(), logging.INFO))

    asyncio.run(HFTBot(cfg).start())


if __name__ == "__main__":
    main()
