$ErrorActionPreference = "Stop"
$RootDir = Split-Path -Parent $PSScriptRoot
Set-Location $RootDir

if (Get-Command python -ErrorAction SilentlyContinue) {
  python scripts/setup_zero_cdn.py
} elseif (Get-Command py -ErrorAction SilentlyContinue) {
  py -3 scripts/setup_zero_cdn.py
} else {
  Write-Error "Python 3 introuvable dans le PATH."
  exit 1
}
