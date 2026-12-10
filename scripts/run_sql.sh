#!/usr/bin/env bash
# P05 — Exécute une requête SQL paramétrée sur Spark SQL (tables Iceberg).
# Usage : bash scripts/run_sql.sh sql/q1_topk_terms.sql RUN_ID=dev PRODUIT=B08YBGCNHP TOPK=10
#
# Les fichiers .sql contiennent des marqueurs {{NOM}}. Ce script les remplace,
# refuse de lancer la requête s'il reste un marqueur, puis exécute sur le conteneur spark.
set -euo pipefail
export MSYS_NO_PATHCONV=1

if [ "$#" -lt 1 ]; then
  echo "Usage : bash scripts/run_sql.sh <fichier.sql> [CLE=valeur ...]"
  exit 2
fi

FILE="$1"; shift
[ -f "$FILE" ] || { echo "Fichier introuvable : $FILE"; exit 1; }

SQL="$(cat "$FILE")"
for kv in "$@"; do
  KEY="${kv%%=*}"
  VALUE="${kv#*=}"
  SQL="${SQL//\{\{$KEY\}\}/$VALUE}"
done

if printf '%s' "$SQL" | grep -q '{{'; then
  echo "Paramètre manquant. Marqueurs restants :"
  printf '%s' "$SQL" | grep -o '{{[A-Z_]*}}' | sort -u
  exit 1
fi

echo "--- $FILE ($*) ---"
# On capture la sortie pour garder le code de retour de spark-sql (pas celui de grep).
OUT=$(docker compose exec -T spark spark-sql -e "$SQL" 2>&1) || STATUS=$?
printf '%s\n' "$OUT" | grep -vE "^(26/|Setting default|To adjust|Spark Web UI|Spark master)" || true
exit "${STATUS:-0}"
