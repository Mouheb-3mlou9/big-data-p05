#!/usr/bin/env bash
# P05 — Lance le dashboard Streamlit sur 127.0.0.1:8501.
# Usage : bash scripts/run_dashboard.sh
# Prérequis : .venv créé (voir README) et exports Parquet présents (scripts/export_dashboard.sh).
set -euo pipefail

cd "$(dirname "$0")/.."

PY=".venv/Scripts/python.exe"
if [ ! -x "$PY" ]; then
  echo "Environnement Python absent. Crée-le :"
  echo '  "$LOCALAPPDATA/Programs/Python/Python313/python.exe" -m venv .venv'
  echo '  .venv/Scripts/python.exe -m pip install -r dashboard/requirements.txt'
  exit 1
fi

if ! ls dashboard/data/*.parquet >/dev/null 2>&1; then
  echo "Exports Parquet absents. Lance d'abord : bash scripts/export_dashboard.sh"
  exit 1
fi

exec "$PY" -m streamlit run dashboard/app.py \
  --server.address 127.0.0.1 \
  --server.port 8501 \
  --server.headless true \
  --browser.gatherUsageStats false
