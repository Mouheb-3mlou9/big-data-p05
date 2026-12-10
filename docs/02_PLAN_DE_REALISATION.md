# P05 — Plan de réalisation (14 étapes, avec dépendances)

Chaque étape produit un **livrable vérifiable** et une **preuve**. Une étape dépendante ne démarre qu'après confirmation.

| # | Étape | Dépend de | Livrable | Preuve de réussite |
|---|---|---|---|---|
| 1 | Cadrage, checklist, architecture, plan | — | `docs/00`, `docs/01`, ce plan | Vous validez les décisions (§11 de `docs/00`) |
| 2 | Environnement : Docker (HDFS + YARN), Maven, Spark 3.5 + Iceberg 1.6.1, Python 64 bits | 1 | `docker/`, `scripts/env_check.sh` | `hadoop version`, `hdfs dfs -ls /`, table Iceberg de test créée puis lue en SQL |
| 3 | Ingestion bronze : téléchargement, `sha256`, manifeste, dépôt HDFS | 2 | `ingest/download_appliances.sh`, manifeste | `/p05/bronze/...` visible dans HDFS, hash reproductible |
| 4 | Préparation : extracteur streaming, validation, dédoublonnage, NLP v1, silver + rejets | 3 | `prep/prepare.py`, `prep/nlp_config_v1.json` | Compteurs acceptés/rejetés par motif, `N` archivé, test T01/T02 |
| 5 | Corpus jouet + valeurs attendues (calculées à la main) | 4 | `tests/toy/`, `tests/expected_mr*.tsv` | Tableau attendu vs réel documenté |
| 6 | MR1 Java + Combiner + tests | 5 | `jobs/mr1/` | T03 : fréquences exactes, `Σ tf_raw` cohérente |
| 7 | MR2 Java (DF, N, TF-IDF) + Top-K stable | 6 | `jobs/mr2/` | T04 : `df`, `N`, `tfidf` exacts, `1 ≤ df ≤ N`, pas de NaN |
| 8 | MR3 Java + Combiner | 5 | `jobs/mr3/` | T05 : classes = effectif, moyenne ∈ [1,5], mois corrects |
| 9 | Ordonnanceur + manifests de run + refus des entrées incohérentes | 6,7,8 | `scripts/run_pipeline.sh` | MR1→MR2 et MR3, runs séparés, aucune écriture silencieuse |
| 10 | Intégration Iceberg (Spark SQL) + tables silver/gold | 9 | `iceberg/ddl.sql`, `iceberg/load_*.py` | `SELECT count(*)` = lignes des sorties MR, T07 |
| 11 | Requêtes SQL d'analyse (Top-K, comparaison, évolution) | 10 | `sql/q1..q3.sql` | Résultats reproductibles + commentaire d'analyse |
| 12 | Dashboard Streamlit | 10 | `dashboard/` | Captures, avertissement faible effectif, aucun `user_id` |
| 13 | Mesures & tests complets (2 lots) | 11, 12 | `benchmarks/`, `docs/04_TESTS.md` | Temps/taille par lot, T01–T10 avec résultats |
| 14 | Livrables : README, rapport technique, schémas, guide de démo, soutenance | 13 | `README.md`, `docs/RAPPORT.md`, `docs/SOUTENANCE.md` | Un tiers relance tout en suivant le README |

## Ordre conseillé sur 6 semaines

| Semaine | Étapes | Objectif |
|---|---|---|
| S1 | 1, 2 | Environnement prouvé (le plus gros risque technique) |
| S2 | 3, 4, 5 | Bronze + silver + corpus jouet |
| S3 | 6, 7 | MR1 et MR2 validés sur corpus jouet |
| S4 | 8, 9 | MR3 + ordonnancement |
| S5 | 10, 11, 12 | Iceberg, SQL, dashboard |
| S6 | 13, 14 | Mesures, rapport, démonstration |

## Règles de travail

1. Une étape = un objectif = une vérification.
2. Toute commande est donnée avec son terminal, son effet et son résultat attendu.
3. Aucun « ça marche » sans sortie réelle affichée.
4. Si une erreur apparaît, on la traite avant d'avancer.
