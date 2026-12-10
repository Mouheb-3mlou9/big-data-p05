#!/usr/bin/env bash
# P05 — Téléchargement des métadonnées produits Amazon Reviews 2023 (Appliances).
# Source : McAuley Lab (UC San Diego). Utilisées uniquement pour afficher un titre lisible.
# Usage : bash scripts/download_meta.sh
set -euo pipefail

URL="https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/meta_categories/meta_Appliances.jsonl.gz"
DIR="$(cd "$(dirname "$0")/.." && pwd)/data/raw"
FILE="$DIR/meta_Appliances.jsonl.gz"

mkdir -p "$DIR"

EXPECTED=$(curl -sIL "$URL" | tr -d '\r' | awk 'tolower($1)=="content-length:"{v=$2} END{print v}')
if [ -z "${EXPECTED:-}" ]; then
  echo "Taille distante illisible : vérifie l'URL ou la connexion."
  exit 1
fi
echo "Taille annoncée : $EXPECTED octets"

for i in $(seq 1 100); do
  SIZE=$(stat -c %s "$FILE" 2>/dev/null || echo 0)
  if [ "$SIZE" -ge "$EXPECTED" ]; then break; fi
  echo "Tentative $i — $SIZE / $EXPECTED octets"
  curl -sSL --retry 5 --retry-all-errors --retry-delay 5 -C - -o "$FILE" "$URL" || sleep 5
done

SIZE=$(stat -c %s "$FILE")
if [ "$SIZE" -lt "$EXPECTED" ]; then
  echo "ERREUR : téléchargement incomplet ($SIZE / $EXPECTED)"; exit 1
fi

sha256sum "$FILE" | cut -d' ' -f1 > "$FILE.sha256"
echo "OK : $FILE ($SIZE octets)"
echo "sha256 : $(cat "$FILE.sha256")"
echo "Aperçu des champs de la première ligne :"
gzip -dc "$FILE" | head -1 | python -c "import json,sys; d=json.loads(sys.stdin.read()); print(sorted(d.keys()))"
