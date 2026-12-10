-- P05 — Lakehouse : namespaces et tables Iceberg
-- Catalogue : p05 (type hadoop), warehouse hdfs://hadoop:9000/p05/warehouse
-- Exécution : docker compose exec -T spark spark-sql -f /project/iceberg/ddl.sql
--
-- Deux règles de syntaxe Spark SQL appliquées ici :
--   1. COMMENT de table se place AVANT TBLPROPERTIES.
--   2. Pas d'apostrophe dans un commentaire : Spark échappe avec \ et pas avec ''.
--
-- ATTENTION : CREATE TABLE IF NOT EXISTS ne modifie JAMAIS une table existante.
-- Si le contrat des colonnes change, il faut un ALTER TABLE (ou supprimer la table).
-- Rejouer ce fichier est sans danger : il ne crée que ce qui manque.

CREATE NAMESPACE IF NOT EXISTS p05.silver
COMMENT 'P05 - avis nettoyes et normalises (preparateur streaming)';

CREATE NAMESPACE IF NOT EXISTS p05.gold
COMMENT 'P05 - resultats analytiques des jobs MapReduce MR1, MR2, MR3';

-- SILVER : un enregistrement par avis accepte, tokens deja normalises.
CREATE TABLE IF NOT EXISTS p05.silver.reviews (
  review_key   STRING  COMMENT 'identifiant technique stable (empreinte sha256 tronquee)',
  parent_asin  STRING  COMMENT 'identifiant produit de regroupement',
  month        STRING  COMMENT 'mois de avis, format YYYY-MM en UTC',
  rating       INT     COMMENT 'note de 1 a 5',
  token_count  INT     COMMENT 'nombre de tokens conserves',
  tokens       ARRAY<STRING> COMMENT 'texte tokenise, stop words retirees, negations conservees',
  run_id       STRING  COMMENT 'identifiant du run : dev ou validation'
)
USING iceberg
-- month est une chaine YYYY-MM : partition d identite (months() exigerait une date)
PARTITIONED BY (month)
COMMENT 'P05 silver - avis nettoyes'
TBLPROPERTIES ('format-version' = '2');

-- GOLD : sortie MR2 (TF-IDF). La partition par produit accelere les requetes Top-K.
CREATE TABLE IF NOT EXISTS p05.gold.product_terms (
  parent_asin  STRING,
  term         STRING,
  tf_raw       BIGINT  COMMENT 'occurrences du terme dans tous les avis du produit (MR1)',
  df           BIGINT  COMMENT 'nombre de produits contenant le terme (MR2)',
  n_products   BIGINT  COMMENT 'N du TF-IDF : produits avec document textuel valide',
  tfidf        DOUBLE  COMMENT '(1 + ln(tf_raw)) * ln((N+1)/(df+1))',
  run_id       STRING
)
USING iceberg
PARTITIONED BY (bucket(16, parent_asin))
COMMENT 'P05 gold - termes et scores TF-IDF par produit (MR2)'
TBLPROPERTIES ('format-version' = '2');

-- GOLD : sortie MR3, un enregistrement par produit et par mois.
CREATE TABLE IF NOT EXISTS p05.gold.product_month_metrics (
  parent_asin  STRING,
  month        STRING,
  n_reviews    BIGINT  COMMENT 'nombre de avis du produit pour ce mois',
  rating_sum   BIGINT,
  rating_avg   DOUBLE  COMMENT 'moyenne des notes, toujours dans [1,5]',
  low          BIGINT  COMMENT 'notes 1 et 2',
  neutral      BIGINT  COMMENT 'notes 3',
  high         BIGINT  COMMENT 'notes 4 et 5',
  frac_low     DOUBLE,
  frac_neutral DOUBLE,
  frac_high    DOUBLE,
  run_id       STRING
)
USING iceberg
PARTITIONED BY (month)
COMMENT 'P05 gold - tendances mensuelles des notes (MR3)'
TBLPROPERTIES ('format-version' = '2');

-- GOLD (optionnel) : dimension produits, issue de meta_Appliances.jsonl.gz.
-- run_id garde la tracabilite de la source, meme si la table n est pas encore alimentee.
CREATE TABLE IF NOT EXISTS p05.gold.product_dim (
  parent_asin   STRING,
  title         STRING,
  main_category STRING,
  run_id        STRING
)
USING iceberg
COMMENT 'P05 gold - dimension produits (optionnelle)'
TBLPROPERTIES ('format-version' = '2');
