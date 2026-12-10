#!/usr/bin/env bash
# P05 — Pipeline complet, reproductible, en une commande (exigence F11).
#
#   préparation Python -> dépôt HDFS (silver) -> MR1 -> MR2 -> MR3
#   -> chargement Iceberg -> export Parquet du dashboard
#
# Usage : bash scripts/run_all.sh [run_id] [sample_per10k]
#   bash scripts/run_all.sh demo 100     # 1 % des produits, run "demo"
#
# Prérequis : conteneurs démarrés, data/raw/Appliances.jsonl.gz présent,
#             jar compilé, tables Iceberg créées (scripts/ddl via docker compose).
# Le run choisi doit être NOUVEAU : les jobs refusent d'écraser une sortie.
set -euo pipefail
export MSYS_NO_PATHCONV=1

RUN_ID="${1:-demo}"
SAMPLE="${2:-100}"
cd "$(dirname "$0")/.."

RAW=data/raw/Appliances.jsonl.gz
[ -f "$RAW" ] || { echo "ERREUR : archive absente : $RAW (bash scripts/download_appliances.sh)"; exit 1; }
[ -f jobs/target/p05-mapreduce.jar ] || {
  echo "ERREUR : jar absent. Compile : tools/apache-maven-3.9.9/bin/mvn -f jobs/pom.xml package"; exit 1; }

echo "########## 1/6 Préparation silver (run=$RUN_ID, $SAMPLE/10000 des produits)"
.venv/Scripts/python.exe prep/prepare.py \
  --input "$RAW" --out "data/prep/$RUN_ID" \
  --config prep/nlp_config_v1.json \
  --sample-per10k "$SAMPLE" --run-id "$RUN_ID"

echo "########## 2/6 Dépôt silver sur HDFS"
for kind in tokens ratings; do
  docker compose exec -T hadoop hadoop fs -mkdir -p "/p05/silver/$kind/run=$RUN_ID"
done
docker compose cp "data/prep/$RUN_ID/tokens/reviews_tokens.tsv" hadoop:/tmp/tokens_$RUN_ID.tsv >/dev/null
docker compose cp "data/prep/$RUN_ID/ratings/reviews_ratings.tsv" hadoop:/tmp/ratings_$RUN_ID.tsv >/dev/null
docker compose cp "data/prep/$RUN_ID/manifest_prep.json" hadoop:/tmp/manifest_prep_$RUN_ID.json >/dev/null
docker compose exec -T hadoop hadoop fs -put -f "/tmp/tokens_$RUN_ID.tsv" "/p05/silver/tokens/run=$RUN_ID/reviews_tokens.tsv"
docker compose exec -T hadoop hadoop fs -put -f "/tmp/ratings_$RUN_ID.tsv" "/p05/silver/ratings/run=$RUN_ID/reviews_ratings.tsv"
docker compose exec -T hadoop hadoop fs -put -f "/tmp/manifest_prep_$RUN_ID.json" "/p05/silver/manifest_prep_$RUN_ID.json"
docker compose exec -T hadoop hadoop fs -ls "/p05/silver/tokens/run=$RUN_ID" "/p05/silver/ratings/run=$RUN_ID"

echo "########## 3/6 Jobs MapReduce (MR1 -> MR2 -> MR3)"
bash scripts/run_gold.sh "$RUN_ID" 2

echo "########## 4/6 Chargement des tables Iceberg"
docker compose exec -T spark spark-submit /project/iceberg/load_gold.py --run-id "$RUN_ID" 2>&1 \
  | grep -E "^\[load\]|^\[check\]|Error|Traceback"

echo "########## 5/6 Export Parquet pour le dashboard"
bash scripts/export_dashboard.sh

echo "########## 6/6 Terminé"
echo "Run $RUN_ID chargé. Vérifier : bash scripts/run_sql.sh sql/q1_topk_terms.sql RUN_ID=$RUN_ID PRODUIT=<id> TOPK=10"
