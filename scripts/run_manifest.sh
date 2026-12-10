#!/usr/bin/env bash
# P05 — Écrit le manifeste d'un run gold : /p05/gold/_runs/<run_id>.json (NF07).
# Usage : bash scripts/run_manifest.sh <run_id> [reducers]
# Lit le N du manifeste de préparation local et les tailles réelles sur HDFS.
set -euo pipefail
export MSYS_NO_PATHCONV=1

RUN_ID="${1:?Usage : bash scripts/run_manifest.sh <run_id> [reducers]}"
REDUCERS="${2:-2}"
cd "$(dirname "$0")/.."

PREP_LOCAL="data/prep/$RUN_ID/manifest_prep.json"
[ -f "$PREP_LOCAL" ] || { echo "ERREUR : manifeste de préparation absent : $PREP_LOCAL"; exit 1; }

N=$(sed -n 's/.*"n_products_for_tfidf": *\([0-9][0-9]*\).*/\1/p' "$PREP_LOCAL" | head -1)
[ -n "${N:-}" ] || { echo "ERREUR : N introuvable dans $PREP_LOCAL"; exit 1; }

GOLD=/p05/gold
size_of() {
  docker compose exec -T hadoop hadoop fs -du -s "$1" 2>/dev/null | awk '{print $1}' | tr -d '\r'
}
OUT_LOCAL="data/prep/$RUN_ID/manifest_run.json"   # chemin RELATIF : docker compose cp l'exige

cat > "$OUT_LOCAL" <<JSON
{
  "run_id": "$RUN_ID",
  "created_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "jobs": ["mr1_product_tf", "mr2_product_tfidf", "mr3_product_month"],
  "inputs": {
    "tokens": "/p05/silver/tokens/run=$RUN_ID",
    "ratings": "/p05/silver/ratings/run=$RUN_ID",
    "manifest_prep": "/p05/silver/manifest_prep_$RUN_ID.json"
  },
  "parameters": {"n_products_tfidf": $N, "reducers": $REDUCERS},
  "outputs": {
    "mr1_product_tf/run=$RUN_ID": {"bytes": $(size_of "$GOLD/mr1_product_tf/run=$RUN_ID")},
    "mr2_product_tfidf/run=$RUN_ID": {"bytes": $(size_of "$GOLD/mr2_product_tfidf/run=$RUN_ID")},
    "mr3_product_month/run=$RUN_ID": {"bytes": $(size_of "$GOLD/mr3_product_month/run=$RUN_ID")}
  },
  "verification": "3 sorties avec marqueur _SUCCESS ; N lu dans le manifeste de preparation"
}
JSON

docker compose cp "$OUT_LOCAL" "hadoop:/tmp/p05_run_$RUN_ID.json" >/dev/null
docker compose exec -T hadoop hadoop fs -mkdir -p "$GOLD/_runs"
docker compose exec -T hadoop hadoop fs -put -f "/tmp/p05_run_$RUN_ID.json" "$GOLD/_runs/$RUN_ID.json"
echo "Manifeste de run : $GOLD/_runs/$RUN_ID.json (N=$N, reduceurs=$REDUCERS)"
