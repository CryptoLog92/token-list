# CLAUDE.md

## Project Overview

Solana Token Registry (`@solana/spl-token-registry`) — a curated list of Solana blockchain tokens. TypeScript library with a Go-based automerge tool.

## Build & Test Commands

```bash
# Install dependencies
yarn install

# Build (CommonJS + ES modules)
yarn build

# Run all tests (build + lint + prettier + unit)
yarn test

# Unit tests only (requires build first)
npx ava

# Lint
yarn test:lint

# Format check
yarn test:prettier

# Fix formatting and lint
yarn fix
```

## Project Structure

- `src/lib/tokenlist.ts` — Core `TokenListProvider` and `TokenListContainer` classes
- `src/lib/tokenlist.spec.ts` — Unit tests (AVA framework)
- `src/tokens/solana.tokenlist.json` — Static token list data
- `src/index.ts` — Main entry point (re-exports)
- `automerge/` — Go-based CI automation for auto-merging token PRs

## Code Style

- TypeScript with strict mode
- Prettier with single quotes
- ESLint with import ordering (alphabetized, newlines between groups)
- Conventional commits (commitizen with cz-conventional-changelog)

## Key Interfaces

- `TokenListProvider` — Resolves token lists via strategies (Static, GitHub, Solana, CDN)
- `TokenListContainer` — Filters tokens by chain, tags, cluster slug
- `TokenInfo` — Token metadata (address, chainId, decimals, name, symbol, logoURI, tags, extensions)
- `ENV` — Chain IDs (MainnetBeta=101, Testnet=102, Devnet=103)
