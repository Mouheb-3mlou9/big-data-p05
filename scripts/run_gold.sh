#!/usr/bin/env bash
# P05 — Enchaîne les 3 jobs MapReduce pour un run, puis écrit le manifeste de run.
# Usage : bash scripts/run_gold.sh <run_id> [nb_reducers]
# Prérequis : conteneurs démarrés, jar compilé (mvn -f jobs/pom.xml package),
#             silver déjà déposé dans /p05/silver/{tokens,ratings}/run=<run_id>
#
# Ordre imposé : MR1 -> MR2 (MR2 lit la sortie de MR1), MR3 en dernier.
# Aucune sortie n'est écrasée : chaque job refuse un répertoire existant.
set -euo pipefail
export MSYS_NO_PATHCONV=1

RUN_ID="${1:?Usage : bash scripts/run_gold.sh <run_id> [nb_reducers]}"
REDUCERS="${2:-2}"
cd "$(dirname "$0")/.."

JAR=/tmp/p05-mapreduce.jar
SILVER_TOKENS="/p05/silver/tokens/run=$RUN_ID"
SILVER_RATINGS="/p05/silver/ratings/run=$RUN_ID"
GOLD=/p05/gold
MANIFEST_HDFS="/p05/silver/manifest_prep_${RUN_ID}.json"

if [ ! -f jobs/target/p05-mapreduce.jar ]; then
  echo "ERREUR : jobs/target/p05-mapreduce.jar absent. Compile d'abord :"
  echo "  tools/apache-maven-3.9.9/bin/mvn -f jobs/pom.xml package"
  exit 1
fi

docker compose cp jobs/target/p05-mapreduce.jar "hadoop:$JAR" >/dev/null

# N du TF-IDF : lu dans le manifeste de préparation, jamais estimé.
N=$(docker compose exec -T hadoop hadoop fs -cat "$MANIFEST_HDFS" 2>/dev/null \
    | tr -d '\r' | sed -n 's/.*"n_products_for_tfidf": *\([0-9][0-9]*\).*/\1/p' | head -1)
if [ -z "${N:-}" ]; then
  echo "ERREUR : N introuvable dans $MANIFEST_HDFS (manifeste de préparation absent)."
  exit 1
fi
echo "Run=$RUN_ID  N du TF-IDF=$N  reduceurs=$REDUCERS"

run_job() {  # $1 = classe, $2 = étiquette, $3.. = arguments
  local cls="$1" label="$2"; shift 2
  docker compose exec -T hadoop hadoop jar "$JAR" "$cls" "$@" 2>&1 \
    | grep -E "^MR" || true
}

echo "== MR1 : frequences produit/terme =="
run_job tn.isima.p05.mr1.Mr1Driver MR1 "$SILVER_TOKENS" "$GOLD/mr1_product_tf/run=$RUN_ID" "$REDUCERS"
echo "== MR2 : TF-IDF (depend de MR1) =="
run_job tn.isima.p05.mr2.Mr2Driver MR2 "$GOLD/mr1_product_tf/run=$RUN_ID" "$GOLD/mr2_product_tfidf/run=$RUN_ID" "$N" "$REDUCERS"
echo "== MR3 : tendances mensuelles =="
run_job tn.isima.p05.mr3.Mr3Driver MR3 "$SILVER_RATINGS" "$GOLD/mr3_product_month/run=$RUN_ID" "$REDUCERS"

# Contrôle : les trois sorties doivent porter le marqueur _SUCCESS.
for d in mr1_product_tf mr2_product_tfidf mr3_product_month; do
  if ! docker compose exec -T hadoop hadoop fs -test -e "$GOLD/$d/run=$RUN_ID/_SUCCESS"; then
    echo "ERREUR : sortie incomplète pour $d (pas de _SUCCESS)"
    exit 1
  fi
done

# Manifeste de run (traçabilité NF07), écrit par un script dédié et testable seul.
bash scripts/run_manifest.sh "$RUN_ID" "$REDUCERS"
