#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if command -v python3 >/dev/null 2>&1; then
  exec python3 scripts/setup_zero_cdn.py
elif command -v python >/dev/null 2>&1; then
  exec python scripts/setup_zero_cdn.py
else
  echo "Erreur : python3 est requis pour exécuter scripts/setup_zero_cdn.py" >&2
  exit 1
fi
