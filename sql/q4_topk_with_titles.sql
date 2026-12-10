-- Q4 — Top-K des termes d'un produit, avec titre lisible (jointure p05.gold.product_dim)
-- Paramètres : {{RUN_ID}}, {{PRODUIT}}, {{TOPK}}
-- Exécution : bash scripts/run_sql.sh sql/q4_topk_with_titles.sql RUN_ID=dev PRODUIT=B08YBGCNHP TOPK=10
--
-- La dimension produits est globale (run_id = meta_2023) : elle n'est pas filtrée par
-- le run des avis. La jointure se fait sur parent_asin, avec MAX() pour rester correcte
-- si la dimension contenait deux lignes pour un même produit.
-- LEFT JOIN volontaire : un produit absent de la dimension doit quand même afficher
-- son Top-K, avec un titre de remplacement (sinon la requête perdrait des lignes).

WITH info AS (
  SELECT parent_asin,
         MAX(title) AS titre,
         MAX(main_category) AS categorie
  FROM p05.gold.product_dim
  WHERE parent_asin = '{{PRODUIT}}'
  GROUP BY parent_asin
),
classement AS (
  SELECT parent_asin,
         term,
         tf_raw,
         df,
         n_products,
         tfidf,
         ROW_NUMBER() OVER (ORDER BY tfidf DESC, term ASC) AS rang
  FROM p05.gold.product_terms
  WHERE run_id = '{{RUN_ID}}'
    AND parent_asin = '{{PRODUIT}}'
)
SELECT COALESCE(i.titre, '(titre indisponible)') AS titre,
       COALESCE(i.categorie, '(non renseignée)') AS categorie,
       c.rang,
       c.term,
       c.tf_raw,
       c.df,
       c.n_products,
       ROUND(c.tfidf, 4) AS tfidf
FROM classement c
LEFT JOIN info i ON i.parent_asin = c.parent_asin
WHERE c.rang <= {{TOPK}}
ORDER BY c.rang;
