# P05 — Étape 8 : Lakehouse Iceberg (exécution réelle)

Date : 10/12/2026 — run `dev` (2 % des produits : 2 042 produits, 59 155 avis).

## 1. Commandes

```bash
# Création des namespaces et des tables (catalogue p05, type hadoop, warehouse HDFS)
docker compose exec -T spark spark-sql -f /project/iceberg/ddl.sql

# Import des sorties MapReduce + des avis silver (Spark SQL = intégration uniquement)
docker compose exec -T spark spark-submit /project/iceberg/load_gold.py --run-id dev

# Variante sans la table silver
docker compose exec -T spark spark-submit /project/iceberg/load_gold.py --run-id dev --skip-silver
```

## 2. Tables créées

| Table | Partitionnement | Format | Lignes dev | Lignes validation |
|---|---|---|---|---|
| `p05.silver.reviews` | `month` | Iceberg v2 | 59 155 | 237 974 |
| `p05.gold.product_terms` | `bucket(16, parent_asin)` | Iceberg v2 | 295 841 | 1 299 706 |
| `p05.gold.product_month_metrics` | `month` | Iceberg v2 | 16 026 | 75 954 |
| `p05.gold.product_dim` | — | Iceberg v2 | 9 741 (run `meta_2023`) | 9 741 |

Les deux runs cohabitent grâce à la colonne `run_id` (`dev`, `validation`). Les comparaisons de volumes sont dans `docs/05_BENCHMARKS.md`.

Chaque table porte un commentaire lisible et des commentaires de colonnes (formule du TF-IDF, définition de `df`, de `N`, des classes de notes).

## 3. Vérification : comptes identiques entre HDFS et Iceberg

| Contrôle | Fichiers HDFS | Table Iceberg | Résultat |
|---|---|---|---|
| MR2 → `product_terms` | 295 841 | 295 841 | **OK** |
| MR3 → `product_month_metrics` | 16 026 | 16 026 | **OK** |
| Silver tokens → `reviews` | 59 155 | 59 155 | **OK** |
| Produits distincts | 2 042 | 2 042 | **OK** |
| Termes distincts | 24 747 | 24 747 | **OK** |

## 4. Contrôles d'intégrité sur les données chargées

| Requête | Attendu | Observé |
|---|---|---|
| `df > n_products` | 0 | **0** |
| `tfidf` nul, négatif ou NaN | 0 | **0** |
| `low + neutral + high <> n_reviews` | 0 | **0** |
| `rating_avg` hors [1,5] | 0 | **0** |
| `size(tokens) <> token_count` (silver) | 0 | **0** |
| Période des avis (silver) | dates réelles | **2007-01 → 2023-09** |
| `min(tfidf)` / `max(tfidf)` | bornes finies | **0,679052 / 44,270053** |

## 5. Chargement rejouable (correction du 10/12/2026)

Premier défaut trouvé en relecture : le script faisait seulement `append`. Le relancer **dupliquait** les lignes.

Correction : la fonction `load_run()` exécute d'abord `DELETE FROM <table> WHERE run_id = '<run>'`, puis écrit. Un run est donc remplacé, pas empilé.

Preuve : deux exécutions consécutives du chargement donnent les mêmes comptes.

```
chargement 1 : 295841 / 16026 / 59155   -> checks OK
chargement 2 : 295841 / 16026 / 59155   -> checks OK   (aucun doublement)
```

## 6. Preuve que ce sont de vraies tables Iceberg

- `p05.gold.product_terms.snapshots` : snapshots créés à chaque commit (chargement + rejeu).
- `p05.gold.product_terms.files` : fichiers Parquet, `record_count` total = 295 841.
- `DESCRIBE EXTENDED` : `Provider = iceberg`, `format-version = 2`, `write.parquet.compression-codec = zstd`, `Part 0 = bucket(16, parent_asin)`.
- Métadonnées sur HDFS : `/p05/warehouse/gold/product_terms/metadata/` contient les `vN.metadata.json`, les manifests Avro, un fichier de snapshot et `version-hint.text`.

## 7. Chemin réel du warehouse

Avec le catalogue `hadoop`, `p05.gold.product_terms` est stockée dans `hdfs:///p05/warehouse/gold/product_terms/`. Le préfixe du catalogue (`p05`) n'apparaît pas dans le chemin.

## 8. Erreurs réelles rencontrées et corrections

| Date | Symptôme | Cause | Correction |
|---|---|---|---|
| 10/12/2026 | `PARSE_SYNTAX_ERROR ... near ''avis (sha256 tronqué)''` | apostrophe échappée par `''` dans un commentaire Spark SQL | commentaires réécrits sans apostrophe |
| 10/12/2026 | même famille d'erreur sur les tables | clause `COMMENT` placée **après** `TBLPROPERTIES` | `COMMENT` déplacé **avant** `TBLPROPERTIES` (grammaire Spark SQL) |
| 10/12/2026 | `TABLE_OR_VIEW_NOT_FOUND` au chargement | le DDL avait échoué, donc aucune table n'existait | DDL corrigé, exécuté, puis chargement relancé |
| 10/12/2026 | rejeu du chargement = doublons | `append` seul | `DELETE` par `run_id` avant écriture |

## 9. Simplifications apportées au code

- Suppression de l'option `.option("quote", "\u0000")` : la normalisation interdit le caractère `"` dans les tokens, donc le TSV est sans ambiguïté et l'option était inutile.
- Suppression de deux `cast()` redondants : le schéma déclaré est déjà `IntegerType`.
- La boucle de vérification couvre désormais les trois tables (gold + silver) et non deux.
- Ajout d'un commentaire explicite sur `CREATE TABLE IF NOT EXISTS` : il ne modifie jamais une table existante.

## 10. Dimension produits (titres lisibles)

`meta_Appliances.jsonl.gz` (66 406 659 octets, sha256 `5a94cffb…`) est déposé dans `/p05/bronze/appliances/meta/`, puis filtré sur les produits du corpus :

```bash
bash scripts/download_meta.sh
python prep/prepare_meta.py --input data/raw/meta_Appliances.jsonl.gz \
  --products data/prep/validation/tokens/reviews_tokens.tsv --out data/prep/meta
# dépôt HDFS (voir §1) puis :
docker compose exec -T spark spark-submit /project/iceberg/load_dim.py --run-id meta_2023
```

| Contrôle | Résultat |
|---|---|
| Lignes méta lues | 94 327 |
| Produits du corpus (union des deux runs) | 9 741 |
| Titres écrits | 9 741 (**couverture 100 %**) |
| Titres vides | 0 |
| Titres tronqués à 300 caractères, balises HTML retirées | oui |
| Lignes dans `p05.gold.product_dim` | 9 741, un seul enregistrement par produit |
| Jointure `product_terms` → `product_dim` | run `dev` 2 042/2 042 ; run `validation` 9 741/9 741 |
| Longueur moyenne d'un titre | 101 caractères |

## 11. Reste à faire

- Dashboard Streamlit qui utilise la dimension produits.
- Rapport technique et guide de démonstration.
