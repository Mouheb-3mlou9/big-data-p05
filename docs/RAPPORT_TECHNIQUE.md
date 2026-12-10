<div class="page-break"></div>

# Rapport technique — Projet P05

## Analyse de sentiments et tendances des avis clients Amazon (catégorie Appliances)

**Formation** : GLSI3  
**Module** : Big Data  
**Auteur** : Msadak Mouheb  
**Encadrante** : Dr. Ing. Takwa Ben Aïcha Gader

<div class="page-break"></div>

## Sommaire

1. Introduction et objectifs  
2. Données source et zone bronze  
3. Architecture : comparaison Lambda / Kappa / Lakehouse  
4. Préparation des données (zone silver)  
5. Jobs Hadoop MapReduce  
   5.1 MR1 — fréquence produit / terme  
   5.2 MR2 — TF-IDF  
   5.3 MR3 — profil mensuel des notes  
6. Résultats et mesures  
7. Intégration Iceberg et requêtes SQL  
8. Restitution : dashboard Streamlit  
9. Code review et corrections appliquées  
10. Tests et preuves  
11. Limites et risques  
12. Conclusion  
Annexe A — Versions retenues  
Annexe B — Structure du projet  
Annexe C — Captures du dashboard  

<div class="page-break"></div>

## 1. Introduction et objectifs

Le projet P05 exploite le jeu de données Amazon Reviews 2023, catégorie Appliances.
Il construit un pipeline Big Data complet, de l'ingestion brute à la restitution
visuelle. Le pipeline calcule :

- la fréquence des termes par produit (TF) ;
- la rareté des termes dans le catalogue (DF et TF-IDF) ;
- l'évolution mensuelle des notes par produit (moyenne, classes basse / neutre / haute).

Le projet est volontairement sans Deep Learning. Les statistiques sont calculées par
des jobs Java Hadoop MapReduce. Iceberg conserve et versionne les résultats. Spark SQL
publie et interroge les tables. Streamlit restitue les résultats.

## 2. Données source et zone bronze

| Élément | Valeur |
|---|---|
| Source | Amazon Reviews 2023, catégorie Appliances (McAuley Lab, UC San Diego) |
| Fichier bronze | `data/raw/Appliances.jsonl.gz` |
| Lignes JSONL | 2 128 605 |
| Taille | 270 209 794 octets |
| SHA-256 | `150f209befceaa6f837abc997065b2d251034bbbda19bebc4ad56dac779730c2` |
| HDFS | `/p05/bronze/appliances/raw/Appliances.jsonl.gz` |
| Manifeste | `data/raw/manifest_ingest.json` |

La zone bronze est une archive immuable. Le fichier source et son manifeste sont
conservés sans retraitement destructif. Le manifeste enregistre la provenance, la
taille, le hash et la date de téléchargement.

## 3. Architecture : comparaison Lambda / Kappa / Lakehouse

| Critère | Lambda | Kappa | Lakehouse (choix retenu) |
|---|---|---|---|
| Chemins de données | Batch + vitesse séparés | Un seul chemin streaming | Batch analytique + tables versionnées |
| Complexité | Élevée : deux codes à maintenir | Moyenne : streaming partout | Moyenne : couches bronze / silver / gold |
| Reproductibilité | Moyenne | Moyenne | Élevée : versions et manifestes |
| Interrogation SQL | Possible mais coûteuse | Possible | Native via Iceberg + Spark SQL |
| Adaptation au projet | Surdimensionnée | Inutile (pas de temps réel) | Adaptée : jobs Java + tables Iceberg |

Le projet retient le Lakehouse. Les calculs lourds restent en Hadoop MapReduce Java.
Spark SQL sert uniquement à intégrer et à interroger les tables Iceberg.

Schéma général du pipeline :

```text
        Internet / McAuley Lab
        Appliances.jsonl.gz (2,1 M avis, 94 300 produits)
                 |
                 | 1. téléchargement + sha256 + manifeste
                 v
HDFS BRONZE /p05/bronze/appliances/raw/Appliances.jsonl.gz (immuable)
                 |
                 | 2. préparateur streaming (Python)
                 v
HDFS SILVER /p05/silver/tokens/reviews_tokens.tsv -> MR1, MR2
            /p05/silver/ratings/reviews_ratings.tsv -> MR3
            /p05/silver/rejects/rejects.jsonl
            /p05/silver/manifest_prep.json (N, volumes, hashes)
                 |
        +--------+--------+
        |                 |
        v                 v
   3a. MR1            3b. MR3
        |                 |
        v                 |
   3c. MR2              |
        |                 |
        +--------+--------+
                 |
                 v
HDFS GOLD /p05/gold/mr1_product_tf/
          /p05/gold/mr2_product_tfidf/
          /p05/gold/mr3_product_month/
          /p05/gold/_runs/<run_id>.json
                 |
                 | 4. Spark SQL (lecture HDFS + écriture Iceberg)
                 v
APACHE ICEBERG (HDFS) /p05/warehouse
  p05.silver.reviews
  p05.gold.product_terms (tf_raw, df, n_products, tfidf)
  p05.gold.product_month_metrics
  p05.gold.product_dim (optionnel : titre, catégorie)
                 |
                 | 5. SQL (Top-K, comparaison, évolution)
                 v
        Streamlit (pandas / pyarrow sur Iceberg ou exports)
```

Rôles des composants :

| Composant | Rôle exact dans le projet | Ce qu'il ne fait pas |
|---|---|---|
| HDFS | Archive bronze immuable, zones silver / gold, warehouse Iceberg | — |
| Préparateur streaming (Python) | Valide, nettoie, tokenise, écrit silver + journal de rejets | Ne calcule aucune statistique analytique |
| Java Hadoop MapReduce | MR1, MR2, MR3 : seuls moteurs des statistiques | N'écrit pas dans Iceberg |
| YARN | Exécution et suivi des 3 jobs | — |
| Spark SQL + Iceberg runtime | Intégration des sorties MR vers tables Iceberg, requêtes SQL | Ne recalcule ni TF-IDF ni tendances |
| Streamlit | Lecture des tables, visualisations, filtres, effectifs | Ne calcule pas les indicateurs officiels |

Point d'architecture à défendre : MapReduce calcule, Iceberg conserve et versionne,
Spark SQL publie et interroge, Streamlit restitue. Aucune couche ne remplace une autre.

## 4. Préparation des données (zone silver)

Sélection déterministe des produits : `sha256(parent_asin) mod 10000 < sample_per10k`.
Aucun `user_id` n'est lu ni écrit. La normalisation est versionnée par
`prep/nlp_config_v1.json`.

| Compteur | dev (2 %) | validation (10 %) |
|---|---:|---:|
| Lignes lues | 2 128 605 | 2 128 605 |
| Avis acceptés | 59 155 | 237 974 |
| Produits | 2 042 | 9 741 |
| Tokens totaux | 1 073 370 | 4 041 116 |
| Doublons | 627 | 2 488 |
| Textes vides | 71 | 244 |
| Avis vides (no_tokens_left) | 139 | 532 |

## 5. Jobs Hadoop MapReduce

### 5.1 MR1 — fréquence produit / terme

- Entrée : `reviews_tokens.tsv` (silver).
- Mapper : pour chaque avis, émet `(parent_asin, term) -> 1` pour chaque token.
- Combiner : addition locale des compteurs.
- Shuffle : regroupement par paire `(parent_asin, term)`.
- Reducer : somme des compteurs -> `tf_raw`.
- Sortie : `parent_asin \t term \t tf_raw`.

Le Reducer ignore les compteurs inférieurs ou égaux à zéro et les compte dans
`INVALID_COUNTERS`. Il compte aussi les paires écrites dans `PAIRS_WRITTEN`.

### 5.2 MR2 — TF-IDF

- Entrée : sortie MR1.
- Mapper : émet `term -> parent_asin \t tf_raw`.
- Shuffle : regroupement par terme.
- Reducer : calcule `df(term)`, puis pour chaque produit :

  `tfidf = (1 + ln(tf_raw)) * ln((N + 1) / (df + 1))`

- `N` vient du manifeste de préparation (`n_products_for_tfidf`).
- Sortie : `parent_asin \t term \t tf_raw \t df \t N \t tfidf`.

Interprétation de la formule :

- `1 + ln(tf_raw)` atténue les très grandes fréquences (log-saturation) ;
- `df` est le nombre de produits où le terme apparaît au moins une fois ;
- `ln((N + 1) / (df + 1))` donne un poids élevé aux termes rares ;
- le `+1` évite `ln(0)` et `ln(1)`.

### 5.3 MR3 — profil mensuel des notes

- Entrée : `reviews_ratings.tsv` (silver).
- Mapper : émet `(parent_asin, month) -> StatsWritable(rating)`.
- Combiner : addition des compteurs.
- Shuffle : regroupement par `(parent_asin, month)`.
- Reducer : calcule `n_reviews`, `rating_sum`, `rating_avg`, `low`, `neutral`,
  `high`, `frac_low`, `frac_neutral`, `frac_high`.
- Sortie : une ligne par mois réellement présent. Un mois sans avis est absent.

Contrôles bloquants du Reducer :

- `low + neutral + high` doit être égal à `n_reviews` ;
- `1 <= rating_avg <= 5` ;
- `month` au format `YYYY-MM`.

Un mois sans avis n'est pas écrit. Son absence signifie « pas d'avis » et ne doit
jamais devenir une note zéro.

## 6. Résultats et mesures

| Indicateur | dev | validation |
|---|---:|---:|
| Produits | 2 042 | 9 741 |
| Avis | 59 155 | 237 974 |
| Paires produit / terme (MR1) | 295 841 | 1 299 706 |
| Termes distincts (MR2) | 24 747 | 47 505 |
| Mois produits (MR3) | 16 026 | 75 954 |
| Durée MR1 (ms) | 20 600 | 25 500 |
| Durée MR2 (ms) | 18 700 | 19 600 |
| Durée MR3 (ms) | 19 900 | 17 300 |
| Écart `sum(tf)` vs tokens | 0 | 0 |
| `df > N` | 0 | 0 |
| TF-IDF non fini | 0 | 0 |
| Mois incohérents (MR3) | 0 | 0 |

Le lot validation est 4,0 fois plus gros en avis et 4,8 fois en produits. Le temps
total des jobs ne monte que de 5 %. Le coût fixe YARN domine. Aucune promesse de
speedup n'est faite.

## 7. Intégration Iceberg et requêtes SQL

Tables alimentées par les sorties MapReduce :

- `p05.silver.reviews`
- `p05.gold.product_terms`
- `p05.gold.product_month_metrics`
- `p05.gold.product_dim`

Contrôle d'intégrité (run demo) :

| Table Iceberg | Source | Table | Statut |
|---|---:|---:|---|
| `p05.gold.product_terms` | 153 857 | 153 857 | OK |
| `p05.gold.product_month_metrics` | 8 257 | 8 257 | OK |
| `p05.silver.reviews` | 30 963 | 30 963 | OK |

Requêtes SQL disponibles :

- `sql/q1_topk_terms.sql`
- `sql/q2_compare_terms.sql`
- `sql/q3_monthly_trend.sql`
- `sql/q4_topk_with_titles.sql`
- `sql/q5_products_with_titles.sql`

## 8. Restitution : dashboard Streamlit

Le dashboard Streamlit affiche, pour un produit choisi :

- les termes caractéristiques (TF-IDF) ;
- la distribution des notes ;
- l'anneau MR3 calculé sur la période affichée ;
- l'évolution mensuelle ;
- la carte « Avis sur la période ».

Il utilise uniquement les données réelles exportées depuis Iceberg. Il affiche
l'effectif d'avis et signale les produits sous le seuil de 20 avis.

Vérification du curseur de période (run dev, produit `B08YBGCNHP`) :

| Élément | Valeur |
|---|---|
| Mois disponibles pour le produit | 149 |
| Avis disponibles pour le produit | 7 233 |
| Plage initiale affichée | 2011-03 → 2017-06 |
| Avis sur la plage initiale | 4 279 |
| Mois sur la plage initiale | 75 |
| Anneau MR3 sur la plage initiale | 85,7 % / 10,8 % / 3,58 % |
| Plage courte vérifiée | 2023-04 → 2023-08 |
| Avis sur la plage courte | 35 |
| Mois sur la plage courte | 5 |

La logique est vérifiée par Streamlit AppTest : le changement de période met à jour
l'anneau MR3 et la carte « Avis sur la période ». L'automatisation navigateur ne
déclenche pas de rerun fiable pour les curseurs Streamlit.

## 9. Code review et corrections appliquées

| Domaine | Correction |
|---|---|
| SQL | `q4_topk_with_titles.sql` passé en `LEFT JOIN` |
| SQL | `q5_products_with_titles.sql` sans colonne morte |
| SQL | `run_sql.sh` retourne le vrai code de sortie |
| Dashboard | Produit choisi par `parent_asin` |
| Dashboard | Anneau MR3 calculé sur la période affichée |
| Dashboard | Meilleur mois avec au moins 20 avis |
| Dashboard | `N` protégé |
| Dashboard | Libellés tolérants aux titres absents |
| Export / chargement | Chemin `file://` absolu |
| Export / chargement | Erreur si table vide |
| Export / chargement | `run_id` validé |
| Java | Variable morte supprimée |
| Java | Un seul `StatsWritable` réutilisé |
| Préparation | Note non entière refusée |
| Préparation | Compteur `capped` |
| Préparation | `--max-lines` exact |
| Reproductibilité | Scripts `run_gold.sh`, `run_manifest.sh`, `run_all.sh` |
| Reproductibilité | Fichiers `benchmarks/` et manifeste de run |

## 10. Tests et preuves

| Test | Résultat |
|---|---|
| `mvn test package` | 10 tests, 0 échec, jar reconstruit |
| 5 requêtes SQL sur dev | 5 exécutions, code retour 0 |
| `run_all.sh demo 100` | pipeline complet, exit 0 |
| `run_all.sh tm 50` | pipeline complet, exit 0 |
| `export_dashboard.sh` | 4 jeux exportés, runs dev et validation |
| `tests/test_dashboard_apptest.py` | 6 vérifications OK |
| Contrôle curseur de période (AppTest) | avis et mois se mettent à jour |

## 11. Limites et risques

- Cluster pseudo-distribué à 1 DataNode et 1 NodeManager : pas de preuve de
  scalabilité réelle.
- Un seul run par lot pour les mesures : pas de moyenne ni d'intervalle.
- Le curseur de période du dashboard n'a pas pu être actionné par automatisation
  navigateur ; la logique est vérifiée par AppTest.
- Les titres produits viennent de la dimension optionnelle `product_dim`.
- Aucun modèle de sentiment ni Deep Learning n'est utilisé : un terme à fort
  TF-IDF n'est pas positif ou négatif.

## 12. Conclusion

Le pipeline est complet et reproductible. Les données sont tracées. Les trois jobs
Java MapReduce sont vérifiés. Les tables Iceberg sont alimentées. Les requêtes SQL
sont exécutables. Le dashboard est fonctionnel. Les contrôles d'exactitude
(somme des TF, `df <= N`, TF-IDF fini, cohérence MR3) sont tous à zéro anomalie
sur les deux lots.

<div class="page-break"></div>

## Annexe A — Versions retenues

| Logiciel | Version | État |
|---|---|---|
| Java (JDK) | Temurin 8u514 | Installé |
| Maven | 3.9.9 (local, `tools/`) | Installé |
| Hadoop | 3.3.6 | Docker |
| Spark | 3.5.1 (`bin-hadoop3`) | Docker |
| Iceberg | 1.6.1 (`iceberg-spark-runtime-3.5_2.12`) | Docker |
| Docker Desktop | moteur Linux | À démarrer |
| Python | 3.13 64 bits | Installé |
| Streamlit / pandas / pyarrow / plotly | 1.68 / 3.1 / 26.0 / 7.2 | Installé |

## Annexe B — Structure du projet

```text
P05/
  data/raw/                 # bronze + manifeste
  data/prep/                # silver + manifestes
  prep/                     # préparateur + config NLP
  jobs/                     # modules Java MapReduce
  scripts/                  # run_sql, run_all, run_gold, run_manifest
  iceberg/                  # load et export
  sql/                      # 5 requêtes
  dashboard/                # app Streamlit
  tests/                    # tests AppTest
  docs/                     # documentation
  benchmarks/               # mesures
```

## Annexe C — Captures du dashboard

### Capture 1 — Accueil

![Capture 1 — Accueil](preuves/dashboard_1_accueil.png)

### Capture 2 — Tendances

![Capture 2 — Tendances](preuves/dashboard_2_tendances.png)

### Capture 3 — Faible effectif

![Capture 3 — Faible effectif](preuves/dashboard_3_faible_effectif.png)

### Capture 4 — Après revue de code

![Capture 4 — Après revue de code](preuves/dashboard_4_apres_revue.png)

### Capture 5 — Période

![Capture 5 — Période](preuves/dashboard_5_periode.png)