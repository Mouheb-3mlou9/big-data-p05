#!/usr/bin/env bash
# P05 — Exporte les tables Iceberg vers Parquet pour le dashboard.
# Usage : bash scripts/export_dashboard.sh [topk]
set -euo pipefail
export MSYS_NO_PATHCONV=1

TOPK="${1:-25}"
cd "$(dirname "$0")/.."

docker compose exec -T spark spark-submit /project/iceberg/export_dashboard.py \
  --out /project/dashboard/data --topk "$TOPK" 2>&1 \
  | grep -E "^\[export\]|Traceback|Error"

echo
echo "Fichiers produits :"
find dashboard/data -type f -name '*.parquet' -printf '  %p (%s octets)\n' 2>/dev/null \
  || ls -l dashboard/data/*/*.parquet
