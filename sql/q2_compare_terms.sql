-- Q2 — Comparaison des termes entre deux produits (exigence F08, requête 2)
-- Paramètres : {{RUN_ID}}, {{P1}}, {{P2}} (parent_asin), {{TOPK}}
-- Exécution : bash scripts/run_sql.sh sql/q2_compare_terms.sql RUN_ID=dev P1=B08YBGCNHP P2=B0C35WFNZF TOPK=15
--
-- Un terme absent d'un produit a un TF-IDF nul : il est donc « spécifique » de l'autre.
-- Important : le TF-IDF est relatif au corpus du run. Comparer un run dev et un run
-- validation n'est pas prévu ici ; les deux produits doivent venir du même run.

WITH base AS (
  SELECT term, parent_asin, tf_raw, tfidf, df, n_products
  FROM p05.gold.product_terms
  WHERE run_id = '{{RUN_ID}}'
    AND parent_asin IN ('{{P1}}', '{{P2}}')
),
pivot AS (
  SELECT term,
         MAX(CASE WHEN parent_asin = '{{P1}}' THEN tf_raw END) AS tf_p1,
         MAX(CASE WHEN parent_asin = '{{P2}}' THEN tf_raw END) AS tf_p2,
         MAX(CASE WHEN parent_asin = '{{P1}}' THEN tfidf END) AS tfidf_p1,
         MAX(CASE WHEN parent_asin = '{{P2}}' THEN tfidf END) AS tfidf_p2,
         MAX(df) AS df,
         MAX(n_products) AS n_products
  FROM base
  GROUP BY term
)
SELECT term,
       COALESCE(tf_p1, 0) AS tf_p1,
       COALESCE(tf_p2, 0) AS tf_p2,
       ROUND(COALESCE(tfidf_p1, 0), 4) AS tfidf_p1,
       ROUND(COALESCE(tfidf_p2, 0), 4) AS tfidf_p2,
       df,
       n_products,
       CASE WHEN tfidf_p1 IS NOT NULL AND tfidf_p2 IS NOT NULL THEN 'commun aux deux'
            WHEN tfidf_p1 IS NOT NULL THEN 'spécifique P1'
            ELSE 'spécifique P2' END AS statut
FROM pivot
ORDER BY GREATEST(COALESCE(tfidf_p1, 0), COALESCE(tfidf_p2, 0)) DESC, term ASC
LIMIT {{TOPK}};
