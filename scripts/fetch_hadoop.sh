#!/usr/bin/env bash
# P05 — Téléchargement fiable de Hadoop 3.3.6 + vérification sha512
# Usage : bash scripts/fetch_hadoop.sh
# L'archive est placée dans docker/hadoop/ (ignorée par git) puis copiée dans l'image.
set -euo pipefail

VERSION=3.3.6
DIR="$(cd "$(dirname "$0")/.." && pwd)/docker/hadoop"
FILE="$DIR/hadoop-$VERSION.tar.gz"
URL="https://archive.apache.org/dist/hadoop/common/hadoop-$VERSION/hadoop-$VERSION.tar.gz"

mkdir -p "$DIR"
EXPECTED=$(curl -sIL "$URL" | tr -d '\r' | awk 'tolower($1)=="content-length:"{v=$2} END{print v}')
echo "Taille attendue : $EXPECTED octets"

for i in $(seq 1 80); do
  SIZE=$(stat -c %s "$FILE" 2>/dev/null || echo 0)
  if [ "$SIZE" -ge "$EXPECTED" ]; then break; fi
  echo "Tentative $i — $SIZE / $EXPECTED octets"
  # -C - reprend le fichier partiel au lieu de tout recommencer
  curl -sSL --retry 5 --retry-all-errors --retry-delay 3 -C - -o "$FILE" "$URL" || sleep 4
done

SIZE=$(stat -c %s "$FILE")
if [ "$SIZE" -lt "$EXPECTED" ]; then
  echo "ERREUR : téléchargement incomplet ($SIZE / $EXPECTED)"; exit 1
fi

echo "Vérification sha512..."
curl -sSL "$URL.sha512" -o "$FILE.sha512"
EXPECT_SHA=$(cut -d' ' -f1 "$FILE.sha512")
ACTUAL_SHA=$(sha512sum "$FILE" | cut -d' ' -f1)
if [ "$EXPECT_SHA" != "$ACTUAL_SHA" ]; then
  echo "ERREUR : sha512 différent"; echo "attendu : $EXPECT_SHA"; echo "obtenu  : $ACTUAL_SHA"; exit 1
fi
echo "OK : docker/hadoop/hadoop-$VERSION.tar.gz ($SIZE octets, sha512 $ACTUAL_SHA)"
