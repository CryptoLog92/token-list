<#
.SYNOPSIS
    Configure l'Explorateur Windows pour afficher les dossiers avec apercu des photos.

.DESCRIPTION
    - Active les vignettes (thumbnails) au lieu des icones
    - Active le volet d'apercu
    - Vide le cache des vignettes
    - Applique le modele "Images" aux dossiers cibles

.PARAMETER Path
    Dossier(s) a configurer en mode Images. Defaut : dossier Pictures de l'utilisateur.

.PARAMETER Recurse
    Applique aussi a tous les sous-dossiers.

.EXAMPLE
    .\Configure-PhotoFolders.ps1

.EXAMPLE
    .\Configure-PhotoFolders.ps1 -Path "D:\Photos" -Recurse
#>

[CmdletBinding()]
param(
    [string[]]$Path = @("$env:USERPROFILE\Pictures"),
    [switch]$Recurse
)

Write-Host "=== Configuration de l'affichage des dossiers photos ===" -ForegroundColor Cyan

# 1. Reglages globaux de l'Explorateur (registre utilisateur courant)
Write-Host "`n[1/4] Application des reglages de l'Explorateur..." -ForegroundColor Yellow
$advanced = "HKCU:\Software\Microsoft\Windows\CurrentVersion\Explorer\Advanced"

$settings = @{
    "IconsOnly"            = 0   # Affiche les vignettes
    "ShowPreviewHandlers"  = 1   # Active les gestionnaires d'apercu
    "ListviewShadow"       = 1   # Ombre sous les vignettes
    "ShowPreviewPane"      = 1   # Volet d'apercu visible
    "DisableThumbnailCache" = 0  # Active le cache des vignettes
    "DisableThumbsDBOnNetworkFolders" = 0
}

foreach ($key in $settings.Keys) {
    try {
        Set-ItemProperty -Path $advanced -Name $key -Value $settings[$key] -Force
        Write-Host "  OK : $key = $($settings[$key])" -ForegroundColor Green
    } catch {
        Write-Host "  ECHEC : $key ($_)" -ForegroundColor Red
    }
}

# 2. Vider le cache des vignettes
Write-Host "`n[2/4] Nettoyage du cache des vignettes..." -ForegroundColor Yellow
try {
    Stop-Process -Name explorer -Force -ErrorAction SilentlyContinue
    Start-Sleep -Seconds 1
    $cache = "$env:LOCALAPPDATA\Microsoft\Windows\Explorer"
    Get-ChildItem -Path $cache -Filter "thumbcache_*.db" -ErrorAction SilentlyContinue |
        Remove-Item -Force -ErrorAction SilentlyContinue
    Get-ChildItem -Path $cache -Filter "iconcache_*.db" -ErrorAction SilentlyContinue |
        Remove-Item -Force -ErrorAction SilentlyContinue
    Write-Host "  OK : cache vide" -ForegroundColor Green
} catch {
    Write-Host "  Avertissement : $_" -ForegroundColor Yellow
}

# 3. Appliquer le modele "Pictures" aux dossiers cibles
Write-Host "`n[3/4] Application du modele Images aux dossiers..." -ForegroundColor Yellow

function Set-FolderViewPictures {
    param([string]$FolderPath)

    if (-not (Test-Path $FolderPath)) {
        Write-Host "  IGNORE (introuvable) : $FolderPath" -ForegroundColor DarkYellow
        return
    }

    $iniPath = Join-Path $FolderPath "desktop.ini"

    # Retire les attributs s'il existe deja
    if (Test-Path $iniPath) {
        attrib -s -h -r $iniPath 2>$null
    }

    $content = @"
[ViewState]
Mode=
Vid=
FolderType=Pictures
"@

    Set-Content -Path $iniPath -Value $content -Encoding ASCII -Force

    # Replace les attributs systeme/cache sur desktop.ini et lecture seule sur le dossier
    attrib +s +h $iniPath 2>$null
    attrib +r $FolderPath 2>$null

    Write-Host "  OK : $FolderPath" -ForegroundColor Green
}

foreach ($p in $Path) {
    $resolved = Resolve-Path -Path $p -ErrorAction SilentlyContinue
    if (-not $resolved) {
        Write-Host "  Chemin introuvable : $p" -ForegroundColor Red
        continue
    }

    Set-FolderViewPictures -FolderPath $resolved.Path

    if ($Recurse) {
        Get-ChildItem -Path $resolved.Path -Directory -Recurse -ErrorAction SilentlyContinue |
            ForEach-Object { Set-FolderViewPictures -FolderPath $_.FullName }
    }
}

# 4. Relancer l'Explorateur
Write-Host "`n[4/4] Redemarrage de l'Explorateur..." -ForegroundColor Yellow
if (-not (Get-Process -Name explorer -ErrorAction SilentlyContinue)) {
    Start-Process explorer
}
Write-Host "  OK" -ForegroundColor Green

Write-Host "`n=== Termine ===" -ForegroundColor Cyan
Write-Host "Astuce : dans un dossier, utilise Ctrl+Molette pour ajuster la taille des vignettes." -ForegroundColor Gray
