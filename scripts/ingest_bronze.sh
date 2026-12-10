#!/usr/bin/env bash
# P05 - Étape 3 : dépôt de l'archive brute en zone BRONZE (HDFS) + manifeste d'ingestion.
# Usage : bash scripts/ingest_bronze.sh
# Prérequis : data/raw/Appliances.jsonl.gz téléchargé (scripts/download_appliances.sh),
#             conteneurs démarrés (docker compose up -d)
set -euo pipefail
export MSYS_NO_PATHCONV=1

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SRC="$ROOT/data/raw/Appliances.jsonl.gz"
DEST_DIR=/p05/bronze/appliances/raw
MANIFEST_LOCAL="$ROOT/data/raw/manifest_ingest.json"
URL="https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Appliances.jsonl.gz"

if [ ! -f "$SRC" ]; then
  echo "ERREUR : archive absente : $SRC"
  exit 1
fi
if [ ! -f "$SRC.sha256" ]; then
  echo "Calcul du sha256 manquant..."
  sha256sum "$SRC" | cut -d' ' -f1 > "$SRC.sha256"
fi

SHA=$(cat "$SRC.sha256")
SIZE=$(stat -c %s "$SRC")

echo "Dépôt de l'archive en HDFS (bronze, immuable)..."
# chemin relatif obligatoire : docker compose cp n'accepte pas les chemins /c/... de Git Bash
cd "$ROOT"
docker compose cp data/raw/Appliances.jsonl.gz hadoop:/tmp/Appliances.jsonl.gz >/dev/null
docker compose exec -T hadoop hadoop fs -mkdir -p "$DEST_DIR"
docker compose exec -T hadoop hadoop fs -put -f /tmp/Appliances.jsonl.gz "$DEST_DIR/Appliances.jsonl.gz"

echo "Vérification de l'empreinte côté HDFS..."
HDFS_SHA=$(docker compose exec -T hadoop bash -c "hadoop fs -cat $DEST_DIR/Appliances.jsonl.gz | sha256sum | cut -d' ' -f1" | tr -d '\r')
if [ "$SHA" != "$HDFS_SHA" ]; then
  echo "ERREUR : sha256 HDFS ($HDFS_SHA) différent du local ($SHA)"
  exit 1
fi

LN=$(gzip -dc "$SRC" | wc -l)

cat > "$MANIFEST_LOCAL" <<JSON
{
  "dataset": "Amazon Reviews 2023 - Appliances",
  "provider": "McAuley Lab, UC San Diego",
  "portal": "https://amazon-reviews-2023.github.io/main.html",
  "url": "$URL",
  "downloaded_utc": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "local_path": "data/raw/Appliances.jsonl.gz",
  "hdfs_path": "$DEST_DIR/Appliances.jsonl.gz",
  "size_bytes": $SIZE,
  "sha256": "$SHA",
  "hdfs_sha256": "$HDFS_SHA",
  "lines": $LN,
  "usage": "projet pedagogique; conserver la reference; ne pas redistribuer; ne pas exposer user_id"
}
JSON

docker compose cp data/raw/manifest_ingest.json hadoop:/tmp/manifest_ingest.json >/dev/null
docker compose exec -T hadoop hadoop fs -put -f /tmp/manifest_ingest.json /p05/bronze/appliances/manifest_ingest.json

echo "=== Bronze HDFS ==="
docker compose exec -T hadoop hadoop fs -ls -h /p05/bronze/appliances /p05/bronze/appliances/raw
echo "Lignes brutes : $LN"
echo "Manifeste : data/raw/manifest_ingest.json"
