#!/usr/bin/env bash
# P05 — Vérification de l'environnement (étape 2)
# Usage : bash scripts/env_check.sh   (depuis la racine du projet, Git Bash)
#
# MSYS_NO_PATHCONV=1 empêche Git Bash de transformer "/p05" en chemin Windows
# avant de l'envoyer dans le conteneur.
set -u
export MSYS_NO_PATHCONV=1
fail=0

section() { echo; echo "=== $1 ==="; }

section "Docker"
docker version --format 'Docker server: {{.Server.Version}}' || fail=1
docker compose version || fail=1

section "Hadoop / HDFS / YARN"
docker compose exec -T hadoop hadoop version 2>/dev/null | head -2 || fail=1
docker compose exec -T hadoop hdfs dfsadmin -report 2>/dev/null | grep -E "Live datanodes|Configured Capacity" | head -2 || fail=1
docker compose exec -T hadoop yarn node -list 2>/dev/null | tail -2 || fail=1

section "Arborescence HDFS"
docker compose exec -T hadoop hdfs dfs -ls /p05 2>/dev/null || fail=1

section "Spark + Iceberg"
docker compose exec -T spark spark-submit --version 2>&1 | grep -E "version 3|Scala" || fail=1
docker compose exec -T spark bash -c 'ls /opt/spark/jars | grep iceberg' || fail=1

section "Maven / JDK locaux"
(unset MSYS_NO_PATHCONV; tools/apache-maven-3.9.9/bin/mvn -v 2>&1 | head -3) || fail=1

echo
if [ "$fail" -eq 0 ]; then
  echo "RESULTAT : environnement OK"
else
  echo "RESULTAT : au moins une vérification a échoué (voir ci-dessus)"
fi
