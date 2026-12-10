# P05 — Étape 2 : environnement de développement

Objectif : disposer d'un **HDFS réel**, d'un **YARN réel**, d'un **Spark 3.5.1 avec Iceberg 1.6.1** et d'un **Maven**, le tout reproductible.

## 1. Décision d'architecture (et pourquoi)

| Option | Verdict |
|---|---|
| Docker Compose (Hadoop 3.3.6 + Spark 3.5.1) | **Retenue.** HDFS + YARN réels, environnement identique pour tout le monde, rien installé dans Windows, tout est relancé par `docker compose up`. |
| Hadoop natif Windows + winutils | Repli uniquement. Fragile (winutils, droits, chemins), difficile à reproduire chez un camarade. |
| MapReduce en mode local (sans HDFS/YARN) | **Refusée.** Le PDF exige HDFS et YARN ; ce mode ne prouve rien. |

Matériel constaté : 16 Go de RAM, 12 processeurs logiques, 157 Go libres sur `C:`, WSL2 avec la distribution `Ubuntu` (version 2). Docker Desktop est installé.

## 2. Composants et versions

| Composant | Version | Emplacement |
|---|---|---|
| JDK (hôte, pour Maven) | Temurin 8u514 | `C:\Program Files\Eclipse Adoptium\jdk-8.0.514.1-hotspot` |
| Maven | 3.9.9 | `tools/apache-maven-3.9.9/` (non versionné) |
| Hadoop (conteneur) | 3.3.6 | image `p05/hadoop:3.3.6`, construite par `docker/hadoop/Dockerfile` |
| Spark (conteneur) | 3.5.1 | image `p05/spark:3.5.1`, construite par `docker/spark/Dockerfile` |
| Iceberg runtime | 1.6.1 (`iceberg-spark-runtime-3.5_2.12`) | ajouté aux jars de Spark dans l'image |
| Catalogue Iceberg | `hadoop` (warehouse HDFS) | `hdfs://hadoop:9000/p05/warehouse` |

Pourquoi Iceberg 1.6.1 : Iceberg 1.9 et suivants exigent un bytecode JDK 11 ; le poste a un JDK 8, et Spark 3.5 + Iceberg 1.6.1 est un couple documenté et stable. Passer à JDK 11 + Iceberg 1.9+ reste possible plus tard.

## 3. Fichiers créés

```
docker-compose.yml                  # services hadoop et spark
docker/hadoop/Dockerfile            # Hadoop 3.3.6 sur JDK 8
docker/hadoop/entrypoint.sh         # formatage + démarrage NameNode/DataNode/RM/NM/HistoryServer
docker/hadoop/conf/*.xml            # core-site, hdfs-site, yarn-site, mapred-site
docker/spark/Dockerfile             # Spark 3.5.1 + jar Iceberg
docker/spark/conf/spark-defaults.conf  # catalogue p05 + defaultFS HDFS
scripts/env_check.sh                # vérification automatique
```

## 4. Commandes d'installation (depuis Git Bash, racine du projet)

```bash
# 1. Démarrer Docker Desktop (moteur Linux/WSL2)
#    Windows : menu Démarrer > Docker Desktop, attendre "Engine running"

# 1 bis. Télécharger Hadoop 3.3.6 sur l'hôte, avec reprise et contrôle sha512
#        (730 Mo : le réseau peut couper un téléchargement lancé depuis un build Docker)
bash scripts/fetch_hadoop.sh

# 2. Construire les images (Hadoop copié depuis l'hôte, Spark 3.5.1 téléchargé)
docker compose build

# 3. Démarrer les conteneurs
docker compose up -d

# 4. Suivre le démarrage des services Hadoop
docker compose logs -f hadoop

# 5. Vérifier l'environnement complet
bash scripts/env_check.sh
```

URL des interfaces web : NameNode http://localhost:9870 · YARN http://localhost:8088 · JobHistory http://localhost:19888.

## 5. Vérifications (résultats réels, 10/12/2026)

- [x] `docker compose ps` : `p05-hadoop` et `p05-spark` en `Up`
- [x] `hadoop version` : **Hadoop 3.3.6**
- [x] `hdfs dfsadmin -report` : **Live datanodes (1)**, 1006.85 GB configurés
- [x] `yarn node -list` : `hadoop:41493  RUNNING  0`
- [x] `hdfs dfs -ls /p05` : bronze, silver, gold, tmp, warehouse créés
- [x] `spark-submit --version` : **3.5.1**, Scala 2.12.18, OpenJDK 11 dans le conteneur
- [x] `/opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.6.1.jar` présent
- [x] table Iceberg créée et relue : `p05.test.t` → `SELECT count(*)` = **3**
- [x] pipeline jouet exécuté sur YARN : MR1 (16 paires, 23 tokens), MR2 (16 lignes, 11 termes, 0 anomalie), MR3 (9 avis, 5 mois, 0 incohérence)
- [x] contrôle de fuite : `grep -c U_FAKE` sur silver et gold = **0** (aucun identifiant utilisateur)

### Valeurs de référence du corpus jouet (calculées à la main, puis constatées)

| Terme / produit | tf_raw | df | N | TF-IDF attendu | TF-IDF obtenu |
|---|---|---|---|---|---|
| quiet / B0TOY0001 | 4 | 2 | 3 | 0.686494 | 0.686494 |
| motor / B0TOY0001 | 2 | 2 | 3 | 0.487088 | 0.487088 |
| loud / B0TOY0001 | 1 | 2 | 3 | 0.287682 | 0.287682 |
| delivery / B0TOY0001 | 1 | 1 | 3 | 0.693147 (= ln 2) | 0.693147 |

| Produit | Mois | n | Σ notes | Moyenne | low / neutral / high |
|---|---|---|---|---|---|
| B0TOY0001 | 2023-01 | 2 | 7 | 3.5 | 1 / 0 / 1 |
| B0TOY0001 | 2023-02 | 2 | 8 | 4.0 | 0 / 1 / 1 |
| B0TOY0002 | 2023-03 | 2 | 6 | 3.0 | 1 / 0 / 1 |
| B0TOY0003 | 2023-03 | 2 | 6 | 3.0 | 1 / 0 / 1 |

Le mois 2023-02 de B0TOY0002 contient 1 avis (rating 4) : il est bien écrit avec `n=1`, pas fondu avec un autre mois.

## 6. Commandes utiles au quotidien

```bash
# HDFS
docker compose exec hadoop hdfs dfs -ls -h /p05
docker compose exec hadoop hdfs dfs -du -s -h /p05/*
docker compose exec hadoop hdfs dfs -cat /p05/gold/mr1_product_tf/part-r-00000 | head

# YARN
docker compose exec hadoop yarn application -list

# Spark SQL
docker compose exec spark spark-sql

# Arrêt / relance (les données HDFS restent dans le volume hadoop_data)
docker compose stop
docker compose start

# Remise à zéro complète du cluster (DESTRUCTIF : efface HDFS)
docker compose down -v
```

## 7. Erreurs possibles et solutions

| Symptôme | Cause | Solution |
|---|---|---|
| `failed to connect to the docker API ... dockerDesktopLinuxEngine` | Docker Desktop n'est pas démarré | Démarrer Docker Desktop, attendre « Engine running » |
| Le conteneur hadoop redémarre en boucle | NameNode non formaté ou volume corrompu | `docker compose logs hadoop`; en dernier recours `docker compose down -v` puis `up -d` |
| `0 datanodes` / `Live datanodes (0)` | DataNode pas encore enregistré | Attendre 30 s, relancer `hdfs dfsadmin -report` |
| Job YARN bloqué en `ACCEPTED` | RAM insuffisante dans `yarn.nodemanager.resource.memory-mb` | Réduire `mapreduce.map.memory.mb` ou augmenter la mémoire Docker Desktop |
| Spark ne voit pas HDFS | `spark.hadoop.fs.defaultFS` absent | Vérifier `docker/spark/conf/spark-defaults.conf` |
| `ClassNotFoundException: org.apache.iceberg...` | jar Iceberg manquant | Reconstruire l'image Spark |
| `curl: (56) OpenSSL SSL_read: unexpected eof` pendant `docker compose build` | coupure réseau sur un fichier de 730 Mo | Utiliser `scripts/fetch_hadoop.sh` puis reconstruire |

## 8. Journal des incidents réels

| Date | Incident | Cause | Correction appliquée |
|---|---|---|---|
| 2026-12-10 | `docker compose build` échoue sur `hadoop-3.3.6.tar.gz` (`curl: (56)`, code 56) | coupure SSL pendant le téléchargement de 730 Mo depuis un `RUN` Docker | téléchargement déplacé sur l'hôte (`scripts/fetch_hadoop.sh`, reprise `-C -`, contrôle sha512), puis `COPY` dans l'image |
| 2026-12-10 | Job YARN : `Could not find or load main class org.apache.hadoop.mapreduce.v2.app.MRAppMaster` | les conteneurs YARN ne connaissent pas `HADOOP_MAPRED_HOME` | ajout de `yarn.app.mapreduce.am.env`, `mapreduce.map.env`, `mapreduce.reduce.env` = `HADOOP_MAPRED_HOME=/opt/hadoop` dans `mapred-site.xml` |
| 2026-12-10 | `hdfs dfs -ls /p05` → `No FileSystem for scheme "C"` | Git Bash convertit `/p05` en chemin Windows avant l'envoi au conteneur | `export MSYS_NO_PATHCONV=1` dans les scripts et les commandes HDFS |
| 2026-12-10 | `spark-sql: executable file not found` | `PATH` du conteneur Spark sans `$SPARK_HOME/bin` | `ENV PATH=${SPARK_HOME}/bin:${PATH}` dans `docker/spark/Dockerfile` |
