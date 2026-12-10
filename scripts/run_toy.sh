#!/usr/bin/env bash
# P05 - Exécution de bout en bout sur le corpus jouet (fictif) déjà présent sur HDFS.
# Usage : bash scripts/run_toy.sh
# Prérequis : conteneurs démarrés, jar compilé (mvn -f jobs/pom.xml package),
#             silver jouet déjà déposé dans /p05/silver/{tokens,ratings}/run=toy
set -euo pipefail
export MSYS_NO_PATHCONV=1

JAR=/tmp/p05-mapreduce.jar
SILVER_TOKENS=/p05/silver/tokens/run=toy
SILVER_RATINGS=/p05/silver/ratings/run=toy
GOLD=/p05/gold
N=3   # N du TF-IDF pour le corpus jouet (3 produits avec document valide)

docker compose cp jobs/target/p05-mapreduce.jar hadoop:$JAR >/dev/null

echo "== MR1 =="
docker compose exec -T hadoop hadoop jar $JAR tn.isima.p05.mr1.Mr1Driver \
  $SILVER_TOKENS $GOLD/mr1_product_tf/run=toy 2 | grep -E "^MR1"

echo "== MR2 (dépend de MR1) =="
docker compose exec -T hadoop hadoop jar $JAR tn.isima.p05.mr2.Mr2Driver \
  $GOLD/mr1_product_tf/run=toy $GOLD/mr2_product_tfidf/run=toy $N 2 | grep -E "^MR2"

echo "== MR3 =="
docker compose exec -T hadoop hadoop jar $JAR tn.isima.p05.mr3.Mr3Driver \
  $SILVER_RATINGS $GOLD/mr3_product_month/run=toy 2 | grep -E "^MR3"

echo "== Résultats =="
docker compose exec -T hadoop hadoop fs -cat "$GOLD/mr1_product_tf/run=toy/part-r-*"
