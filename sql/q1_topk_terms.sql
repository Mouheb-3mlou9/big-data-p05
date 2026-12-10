-- Q1 — Top-K des termes caractéristiques d'un produit (exigence F08, requête 1)
-- Paramètres : {{RUN_ID}} (dev | validation), {{PRODUIT}} (parent_asin), {{TOPK}}
-- Exécution : bash scripts/run_sql.sh sql/q1_topk_terms.sql RUN_ID=dev PRODUIT=B08YBGCNHP TOPK=10
--
-- Tri décroissant par TF-IDF avec départage stable : à score égal, l'ordre
-- alphabétique du terme décide. Le rang ne dépend donc pas du hasard du shuffle.
-- L'effectif d'avis est affiché : sous 20 avis, le classement est signalé comme fragile.

WITH effectif AS (
  SELECT SUM(n_reviews) AS nb_avis
  FROM p05.gold.product_month_metrics
  WHERE run_id = '{{RUN_ID}}'
    AND parent_asin = '{{PRODUIT}}'
),
classement AS (
  SELECT term,
         tf_raw,
         df,
         n_products,
         tfidf,
         ROW_NUMBER() OVER (ORDER BY tfidf DESC, term ASC) AS rang
  FROM p05.gold.product_terms
  WHERE run_id = '{{RUN_ID}}'
    AND parent_asin = '{{PRODUIT}}'
)
SELECT c.rang,
       c.term,
       c.tf_raw,
       c.df,
       c.n_products,
       ROUND(c.tfidf, 4) AS tfidf,
       e.nb_avis,
       CASE WHEN e.nb_avis < 20 THEN 'effectif faible' ELSE 'ok' END AS avertissement
FROM classement c
CROSS JOIN effectif e
WHERE c.rang <= {{TOPK}}
ORDER BY c.rang;
