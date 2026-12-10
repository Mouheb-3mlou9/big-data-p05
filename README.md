# P05 — Analyse distribuée des avis clients et des tendances

Projet Big Data (Mastère 1 IA & DS) : Amazon Reviews 2023 (catégorie *Appliances*), trois jobs **Java Hadoop MapReduce**, tables **Apache Iceberg**, requêtes **Spark SQL**, restitution **Streamlit**.

> **État au 10/12/2026 : pipeline complet exécuté sur les données réelles.**
> 2 128 605 avis ingérés, deux lots calculés (dev 2 %, validation 10 %), tables Iceberg alimentées, 5 requêtes SQL validées, dashboard opérationnel, pipeline rejouable en une commande (`scripts/run_all.sh`).

> **Application en ligne :** https://big-data-p05-grbrso2x5cjquxz6dcmchy.streamlit.app/

## Documents

| Document | Contenu |
|---|---|
| [`docs/00_ANALYSE_PROJET_ET_CHECKLIST.md`](docs/00_ANALYSE_PROJET_ET_CHECKLIST.md) | Exigences du PDF, checklist F01–F11 / NF01–NF08 / T01–T10, barème, décisions |
| [`docs/01_ARCHITECTURE.md`](docs/01_ARCHITECTURE.md) | Architecture bronze/silver/gold, versions, contrats de données et des 3 jobs, tables Iceberg |
| [`docs/02_PLAN_DE_REALISATION.md`](docs/02_PLAN_DE_REALISATION.md) | Étapes, dépendances, livrables |
| [`docs/03_ENVIRONNEMENT.md`](docs/03_ENVIRONNEMENT.md) | Installation Docker, Hadoop, Spark, contrôles |
| [`docs/04_LAKEHOUSE.md`](docs/04_LAKEHOUSE.md) | Tables Iceberg, chargements rejouables, contrôles de comptes |
| [`docs/05_BENCHMARKS.md`](docs/05_BENCHMARKS.md) | Mesures sur deux volumes, effet du Combiner, lecture critique |
| [`docs/06_SQL.md`](docs/06_SQL.md) | Les 5 requêtes, résultats et vérifications |
| [`docs/07_DASHBOARD.md`](docs/07_DASHBOARD.md) | Dashboard : composants, filtres, preuves, limites |
| [`docs/08_REVUE_DE_CODE.md`](docs/08_REVUE_DE_CODE.md) | Revue de code complète, corrections et bilan |
| [`benchmarks/`](benchmarks/) | Mesures machine-lisibles : `run_dev.json`, `run_validation.json`, `run_demo.json` |

## Architecture en une phrase

Les données brutes sont archivées dans **HDFS (bronze)**, validées et tokenisées vers **silver**, les statistiques (fréquences, TF-IDF, tendances mensuelles) sont calculées **uniquement** par les trois jobs **MapReduce Java** vers **gold**, puis chargées dans des **tables Iceberg** par **Spark SQL**, interrogées en SQL et affichées dans **Streamlit**.

## Démarrage rapide

```bash
# 1. Environnement (première fois uniquement)
bash scripts/fetch_hadoop.sh          # Hadoop 3.3.6, 730 Mo, sha512 vérifié
docker compose build && docker compose up -d
bash scripts/env_check.sh              # Docker, HDFS, YARN, Spark, Iceberg

# 2. Compiler les trois jobs Java
tools/apache-maven-3.9.9/bin/mvn -f jobs/pom.xml package

# 3. Données + bronze
bash scripts/download_appliances.sh    # Appliances.jsonl.gz, sha256 vérifié
bash scripts/ingest_bronze.sh          # dépôt HDFS + manifest_ingest.json

# 4. Tables Iceberg
docker compose exec -T spark spark-sql -f /project/iceberg/ddl.sql
```

Interfaces : NameNode http://localhost:9870 · YARN http://localhost:8088 · JobHistory http://localhost:19888

## Pipeline complet en une commande (F11)

```bash
bash scripts/run_all.sh demo 100     # nouveau run, 1 % des produits
```

Enchaîne : préparation silver → dépôt HDFS → MR1 → MR2 → MR3 → chargement Iceberg → export du dashboard.
Chaque job refuse d'écraser une sortie existante : choisis un `run_id` neuf.

Détail des briques :

| Script | Rôle |
|---|---|
| `scripts/download_appliances.sh` / `download_meta.sh` | téléchargement + sha256 |
| `scripts/ingest_bronze.sh` | archive immuable + manifeste d'ingestion |
| `prep/prepare.py` | sélection déterministe, validation, tokenisation, rejets par motif, N du TF-IDF |
| `prep/prepare_meta.py` | dimension produits (titres) |
| `scripts/run_gold.sh` | MR1 → MR2 → MR3 + manifeste `_runs/<run_id>.json` |
| `scripts/run_manifest.sh` | écrit ce manifeste de run (N, tailles, entrées) |
| `scripts/run_all.sh` | pipeline complet de bout en bout |
| `scripts/run_sql.sh` | requête SQL paramétrée |
| `scripts/export_dashboard.sh` / `run_dashboard.sh` | export Parquet puis Streamlit |

## Ce qui est vérifié

| Élément | Preuve |
|---|---|
| Bronze | 2 128 605 avis, 270 209 794 octets, sha256 local = sha256 HDFS |
| Silver | dev 59 155 avis / 2 042 produits ; validation 237 974 / 9 741 ; rejets comptés par motif |
| MR1 / MR2 / MR3 | Java sur YARN, 0 anomalie ; `Σ tf_raw = Σ token_count` (écart 0 sur les 2 lots) |
| Formule TF-IDF | `(1 + ln tf) × ln((N+1)/(df+1))` : 10 tests JUnit verts, valeurs recalculées en SQL |
| Tables Iceberg | 4 tables, format v2, comptes table = comptes HDFS, rejeu sans doublon |
| SQL | 5 requêtes exécutées sur dev et validation (`docs/06_SQL.md`) |
| Volumes (F10) | `benchmarks/run_dev.json`, `run_validation.json` : avis ×4,0 → temps ×1,05 (coût fixe YARN) |
| Reproductibilité (T10) | `scripts/run_all.sh demo 100` : 30 963 avis, 1 055 produits, 3 jobs OK, 3 contrôles Iceberg OK (`benchmarks/run_demo.json`) |
| Dashboard | lancé sur les données réelles : filtres, Top-K, distribution, tendances, alerte < 20 avis |
| Aucun `user_id` | absent du préparateur, des tables et du dashboard |

## Requêtes SQL (F08)

```bash
bash scripts/run_sql.sh sql/q1_topk_terms.sql RUN_ID=dev PRODUIT=B08YBGCNHP TOPK=10
bash scripts/run_sql.sh sql/q2_compare_terms.sql RUN_ID=dev P1=B08YBGCNHP P2=B0C35WFNZF TOPK=15
bash scripts/run_sql.sh sql/q3_monthly_trend.sql RUN_ID=dev PRODUIT=B08YBGCNHP ANNEE_MIN=2022-06
bash scripts/run_sql.sh sql/q4_topk_with_titles.sql RUN_ID=dev PRODUIT=B08YBGCNHP TOPK=10
bash scripts/run_sql.sh sql/q5_products_with_titles.sql RUN_ID=dev MIN_AVIS=20 LIMITE=20
```

`ANNEE_MIN` est obligatoire (le script refuse un marqueur non remplacé).

## Titres produits

```bash
bash scripts/download_meta.sh
python prep/prepare_meta.py --input data/raw/meta_Appliances.jsonl.gz \
  --products data/prep/validation/tokens/reviews_tokens.tsv --out data/prep/meta
# dépôt HDFS dans /p05/silver/product_dim/ puis :
docker compose exec -T spark spark-submit /project/iceberg/load_dim.py --run-id meta_2023
```

9 741 produits, 100 % des produits du corpus ont un titre.

## Dashboard Streamlit

```bash
# Python 64 bits obligatoire (pyarrow n'existe pas en 32 bits)
"$LOCALAPPDATA/Programs/Python/Python313/python.exe" -m venv .venv
.venv/Scripts/python.exe -m pip install -r dashboard/requirements.txt

bash scripts/export_dashboard.sh      # Iceberg -> Parquet
bash scripts/run_dashboard.sh         # http://127.0.0.1:8501
```

Captures : `docs/preuves/`.

## Revue de code et corrections

`docs/08_REVUE_DE_CODE.md` liste les constats (critiques, importants, améliorations), les corrections appliquées et les tests exécutés après chaque correction.
