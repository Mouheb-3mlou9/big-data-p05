# P05 — Architecture technique cible

> Document de conception. Les versions et chemins sont figés ici et devront être confirmés à l'exécution en étape 2.

---

## 1. Schéma général

```
        Internet / McAuley Lab
        Appliances.jsonl.gz  (2,1 M avis, 94 300 produits)
                 │
                 │ ① téléchargement + sha256 + manifeste
                 ▼
 ┌──────────────────────────── HDFS ────────────────────────────┐
 │ BRONZE  /p05/bronze/appliances/raw/Appliances.jsonl.gz        │  immuable
 │         /p05/bronze/appliances/manifest_ingest.json           │
 └───────────────────────────┬───────────────────────────────────┘
                             │ ② préparateur streaming (Python)
                             │    - sélection par hachage de parent_asin
                             │    - validation JSONL, note ∈ [1,5], date, texte
                             │    - dédoublonnage par review_key
                             │    - NLP : minuscules, tokens, stop words, négations
                             │    - user_id jamais écrit
                             ▼
 ┌──────────────────────────── HDFS ────────────────────────────┐
 │ SILVER  /p05/silver/tokens/reviews_tokens.tsv    → MR1, MR2   │
 │         /p05/silver/ratings/reviews_ratings.tsv  → MR3        │
 │         /p05/silver/rejects/rejects.jsonl  (motif par ligne)  │
 │         /p05/silver/manifest_prep.json  (N, volumes, hashes)  │
 └───────────────┬──────────────────────────────┬───────────────┘
                 │ ③a MR1                       │ ③b MR3
                 ▼                              ▼
 ┌──────────────────────── HDFS ────────────────────────────────┐
 │ GOLD  /p05/gold/mr1_product_tf/                               │
 │       /p05/gold/mr2_product_tfidf/   ← entrée = sortie MR1    │
 │       /p05/gold/mr3_product_month/                            │
 │       /p05/gold/_runs/<run_id>.json  (params, N, compta, taille)│
 └───────────────────────────┬───────────────────────────────────┘
                             │ ④ Spark SQL (lecture HDFS + écriture Iceberg)
                             ▼
 ┌──────────────────── Apache Iceberg (HDFS) ────────────────────┐
 │ catalogue hadoop, warehouse hdfs:///p05/warehouse             │
 │ p05.silver.reviews                                            │
 │ p05.gold.product_terms      (tf_raw, df, n_products, tfidf)   │
 │ p05.gold.product_month_metrics                                │
 │ p05.gold.product_dim        (optionnel : titre, catégorie)    │
 └───────────────────────────┬───────────────────────────────────┘
                             │ ⑤ SQL (Top-K, comparaison, évolution)
                             ▼
             Streamlit (pandas / pyarrow sur Iceberg ou exports)
```

## 2. Rôles des composants (PDF §7.2)

| Composant | Rôle exact dans notre projet | Ce qu'il ne fait **pas** |
|---|---|---|
| HDFS | Archive bronze immuable, zones silver/gold, warehouse Iceberg | — |
| Préparateur streaming (Python) | Valide, nettoie, tokenise, écrit silver + journal de rejets | Ne calcule **aucune** statistique analytique (pas de TF, pas de DF, pas de moyenne mensuelle) |
| Java Hadoop MapReduce | MR1, MR2, MR3 : seuls moteurs des statistiques | N'écrit pas dans Iceberg |
| YARN | Exécution et suivi des 3 jobs | — |
| Spark SQL + Iceberg runtime | Intégration des sorties MR → tables Iceberg, requêtes SQL | Ne recalcule ni TF-IDF ni tendances |
| Streamlit | Lecture des tables, visualisations, filtres, effectifs | Ne calcule pas les indicateurs « officiels » |

**Point d'architecture à dire à l'oral** : MapReduce calcule, Iceberg conserve et versionne, Spark SQL publie et interroge, Streamlit restitue. Aucune couche ne remplace une autre.

## 3. Versions retenues (à figer en étape 2)

| Logiciel | Version | Pourquoi cette version | État sur le PC |
|---|---|---|---|
| Java (JDK) | **Temurin 8u514** | Déjà installé ; compatible Hadoop 3.3.6 et Spark 3.5 | ✅ installé (`C:\Program Files\Eclipse Adoptium\jdk-8.0.514.1-hotspot`) |
| Maven | **3.9.9** (local, `tools/`) | Build des modules Java | ✅ installé |
| Hadoop | **3.3.6** | Ligne 3.3 stable, JDK 8, image officielle `apache/hadoop:3.3.6` disponible | ❌ (dans Docker) |
| Spark | **3.5.1** (`bin-hadoop3`) | Ligne 3.5 maintenue par Iceberg ; JDK 8 supporté | ❌ (dans Docker) |
| Iceberg | **1.6.1** (`iceberg-spark-runtime-3.5_2.12`) | Version testée avec Spark 3.5 ; **Iceberg ≥ 1.9 exige un bytecode JDK 11**, donc on reste sur 1.6.1 pour garder JDK 8 | ❌ |
| Docker Desktop | déjà installé, **moteur Linux arrêté** | HDFS + YARN + Spark dans des conteneurs, pas d'installation système lourde | ⚠️ à démarrer |
| Python | **3.13 64 bits** | Le Python 3.10 32 bits du PC ne peut pas installer `pyarrow` ; le 3.13 64 bits fonctionne (`.venv`) | ✅ installé |
| Streamlit / pandas / pyarrow / plotly | 1.68 / 3.1 / 26.0 / 7.2 | Tableau de bord | ✅ installé |

> Remarque : le PDF demande de **vérifier** la compatibilité des versions. Elle sera prouvée en étape 2 par une exécution réelle (`hadoop version`, `spark-sql --version`, création d'une table Iceberg de test), pas par affirmation.

## 4. Deux scénarios d'installation, et le choix

| Scénario | Avantages | Inconvénients sur ce PC (16 Go, 12 cœurs, Windows 11, 157 Go libres) |
|---|---|---|
| **A. Docker Compose : Hadoop 3.3.6 + Spark 3.5 + Iceberg** *(recommandé)* | HDFS/YARN réels, environnement identique pour tout le groupe, rien d'installé dans Windows, `README` rejouable | Docker Desktop doit tourner (WSL2, ~8 Go alloués) |
| B. Hadoop natif Windows + winutils + Spark natif | Pas de Docker | Installation fragile (winutils, chemins, permissions), très difficile à reproduire chez un camarade |
| C. Mode local MapReduce (sans HDFS/YARN) | Simple | **Ne satisfait pas** l'exigence HDFS/YARN du PDF : rejeté |

→ **Scénario A**. Le PC a assez de RAM et de disque. Repli prévu : si WSL2 est indisponible, on passe au scénario B (documenté en étape 2).

## 5. Contrats de données (formats figés)

### 5.1 Silver — tokens (entrée MR1 et MR2)

`/p05/silver/tokens/reviews_tokens.tsv` — TSV, **sans en-tête**, 1 avis par ligne :

| col | champ | type | exemple |
|---|---|---|---|
| 0 | `review_key` | string | `a1f3…` (sha256 tronqué de `parent_asin|asin|timestamp`) |
| 1 | `parent_asin` | string | `B08XYZ1234` |
| 2 | `month` | `YYYY-MM` | `2023-02` |
| 3 | `rating` | int 1..5 | `4` |
| 4 | `token_count` | int ≥ 1 | `37` |
| 5 | `tokens` | chaîne, tokens séparés par un espace | `quiet reliable delivery` |

### 5.2 Silver — notes datées (entrée MR3)

`/p05/silver/ratings/reviews_ratings.tsv` — TSV sans en-tête : `review_key, parent_asin, month, rating`.

### 5.3 Gold — sorties MapReduce

| Job | Chemin | Format (TSV sans en-tête) |
|---|---|---|
| MR1 | `/p05/gold/mr1_product_tf/` | `parent_asin, term, tf_raw` |
| MR2 | `/p05/gold/mr2_product_tfidf/` | `parent_asin, term, tf_raw, df, n_products, tfidf` |
| MR3 | `/p05/gold/mr3_product_month/` | `parent_asin, month, n_reviews, rating_sum, rating_avg, low, neutral, high, frac_low, frac_neutral, frac_high` |

### 5.4 Manifestes (traçabilité NF07)

- `manifest_ingest.json` : URL, date, taille, `sha256`, nombre de lignes brutes.
- `manifest_prep.json` : règle de sélection (hash + seuil), `nlp_config` version + hash, compteurs acceptés/rejetés par motif, **`N`** (produits avec document valide), hashes des sorties silver.
- `_runs/<run_id>.json` : paramètres du job, entrée exacte, durée, taille des sorties, compteurs Hadoop.

## 6. Contrats fonctionnels des 3 jobs (PDF §8)

### MR1 — fréquences lexicales
```
entrée  : (offset, ligne TSV silver tokens)
map     : parent_asin, tokens → pour chaque token : ((parent_asin, token), 1)
combine : somme locale
shuffle : regroupement par clé composée (parent_asin, token)   [partitioner = hash de la clé]
reduce  : Σ compteurs → tf_raw  (ignore les valeurs ≤ 0)
sortie  : parent_asin \t term \t tf_raw
```
Contrôle : pour un produit de contrôle, `Σ tf_raw` = nombre total de tokens retenus de ses avis.

### MR2 — TF-IDF (dépend de MR1)
```
entrée  : sortie MR1
map     : term → (parent_asin, tf_raw)
shuffle : regroupement par term
reduce  : df = nombre de produits distincts ; N = paramètre lu dans le manifeste (contrôlé par comptage)
          tfidf = (1 + ln(tf_raw)) × ln((N+1)/(df+1))
sortie  : parent_asin, term, tf_raw, df, N, tfidf
```
Contrôles : `1 ≤ df ≤ N`, aucun `NaN`/`Inf`, tri décroissant stable avec départage (`tfidf DESC, term ASC`).

### MR3 — tendances mensuelles
```
entrée  : silver ratings
map     : (parent_asin, month) → (1, rating, low, neutral, high)
combine : sommes de compteurs et de notes (jamais une moyenne de moyennes)
shuffle : regroupement par (parent_asin, month)
reduce  : n, Σ notes, moyenne, low/neutral/high, fractions
sortie  : parent_asin, month, n_reviews, rating_sum, rating_avg, low, neutral, high, frac_*
```
Contrôles : `low+neutral+high = n_reviews`, `1 ≤ rating_avg ≤ 5`, mois valide `YYYY-MM`, mois sans avis **absent** (pas de note 0).

### Ordonnancement (PDF §8.4)
```
préparation → MR1 ──► MR2
            └► MR3            (MR1 et MR3 en parallèle, MR2 après MR1)
```
Sorties **jamais écrasées** : `/p05/gold/<job>/run=<run_id>/` + refus si le dataset ou le manifeste est incohérent.

## 7. Tables Iceberg

| Table | Colonnes | Source |
|---|---|---|
| `p05.silver.reviews` | `review_key, parent_asin, month, rating, token_count, tokens array<string>, run_id` | silver tokens |
| `p05.gold.product_terms` | `parent_asin, term, tf_raw, df, n_products, tfidf, run_id` | MR2 |
| `p05.gold.product_month_metrics` | `parent_asin, month, n_reviews, rating_sum, rating_avg, low, neutral, high, frac_low, frac_neutral, frac_high, run_id` | MR3 |
| `p05.gold.product_dim` *(optionnel)* | `parent_asin, title, main_category` | `meta_Appliances.jsonl.gz` |

Catalogue : `org.apache.iceberg.spark.SparkCatalog`, type `hadoop`, warehouse `hdfs:///p05/warehouse`. Format de table v2.

## 8. Requêtes SQL minimales (F08)

1. **Top-K termes par produit** — `ROW_NUMBER() OVER (PARTITION BY parent_asin ORDER BY tfidf DESC, term ASC)` puis filtre `≤ 10`.
2. **Comparaison de termes entre produits** — jointure de `product_terms` sur plusieurs `parent_asin` pour un terme commun, avec `df` et effectif d'avis.
3. **Évolution mensuelle** — `product_month_metrics` ordonné par `month`, avec `n_reviews` visible pour signaler les mois faibles.

## 9. Tableau de bord (F09)

Réalisé en **une page** avec filtres latéraux (run, seuil, catégorie, recherche, produit, période, Top-K).
Sections : en-tête du produit + KPI du run ; Top-K TF-IDF et distribution des notes ; évolution mensuelle ; tableaux de détail.
Règles : effectif d'avis toujours affiché, avertissement sous 20 avis, aucun `user_id`, aucun indicateur « sentiment ». Voir `docs/07_DASHBOARD.md`.
