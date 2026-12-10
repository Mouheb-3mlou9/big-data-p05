#!/usr/bin/env bash
# P05 - Étape 3 : téléchargement du dataset officiel Amazon Reviews 2023 (Appliances).
# Source : McAuley Lab (UC San Diego)
#   portail : https://amazon-reviews-2023.github.io/main.html
#   archive : review_categories/Appliances.jsonl.gz
# Usage : bash scripts/download_appliances.sh
set -euo pipefail

URL="https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Appliances.jsonl.gz"
DIR="$(cd "$(dirname "$0")/.." && pwd)/data/raw"
FILE="$DIR/Appliances.jsonl.gz"

mkdir -p "$DIR"

EXPECTED=$(curl -sIL "$URL" | tr -d '\r' | awk 'tolower($1)=="content-length:"{v=$2} END{print v}')
if [ -z "${EXPECTED:-}" ]; then
  echo "Impossible de lire la taille distante. Vérifie la connexion ou l'URL."
  exit 1
fi
echo "Taille annoncée : $EXPECTED octets"

for i in $(seq 1 200); do
  SIZE=$(stat -c %s "$FILE" 2>/dev/null || echo 0)
  if [ "$SIZE" -ge "$EXPECTED" ]; then break; fi
  echo "Tentative $i — $SIZE / $EXPECTED octets"
  # -C - reprend là où le fichier s'est arrêté
  curl -sSL --retry 5 --retry-all-errors --retry-delay 5 -C - -o "$FILE" "$URL" || sleep 5
done

SIZE=$(stat -c %s "$FILE")
if [ "$SIZE" -lt "$EXPECTED" ]; then
  echo "ERREUR : téléchargement incomplet ($SIZE / $EXPECTED)"; exit 1
fi

echo "Calcul du sha256 (empreinte de la zone bronze)..."
sha256sum "$FILE" | cut -d' ' -f1 > "$FILE.sha256"
echo "OK : $FILE ($SIZE octets)"
echo "sha256 : $(cat "$FILE.sha256")"

echo "Contrôle rapide du contenu (5 premières lignes décompressées) :"
gzip -dc "$FILE" | head -5 | cut -c1-160
