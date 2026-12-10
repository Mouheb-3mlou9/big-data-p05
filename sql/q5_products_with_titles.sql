-- Q5 — Liste des produits d'un run, avec titre lisible, volume d'avis et note moyenne
-- Paramètres : {{RUN_ID}}, {{MIN_AVIS}} (seuil pédagogique, 20 par défaut), {{LIMITE}}
-- Exécution : bash scripts/run_sql.sh sql/q5_products_with_titles.sql RUN_ID=dev MIN_AVIS=20 LIMITE=20
--
-- C'est la requête que le dashboard utilise pour remplir sa liste de produits :
-- l'effectif d'avis et la note moyenne sont affichés AVANT toute conclusion.
-- Le filtre MIN_AVIS est appliqué par HAVING : inutile de recalculer un indicateur
-- « effectif faible » ici, cette colonne serait toujours égale à 'ok'.

WITH stats AS (
  SELECT parent_asin,
         SUM(n_reviews) AS nb_avis,
         ROUND(SUM(rating_sum) / SUM(n_reviews), 3) AS note_moyenne,
         MIN(month) AS premier_mois,
         MAX(month) AS dernier_mois,
         COUNT(*) AS nb_mois
  FROM p05.gold.product_month_metrics
  WHERE run_id = '{{RUN_ID}}'
  GROUP BY parent_asin
)
SELECT s.parent_asin,
       COALESCE(MAX(d.title), '(titre indisponible)') AS titre,
       COALESCE(MAX(d.main_category), '(non renseignée)') AS categorie,
       s.nb_avis,
       s.note_moyenne,
       s.premier_mois,
       s.dernier_mois,
       s.nb_mois
FROM stats s
LEFT JOIN p05.gold.product_dim d ON d.parent_asin = s.parent_asin
GROUP BY s.parent_asin, s.nb_avis, s.note_moyenne, s.premier_mois, s.dernier_mois, s.nb_mois
HAVING s.nb_avis >= {{MIN_AVIS}}
ORDER BY s.nb_avis DESC
LIMIT {{LIMITE}};
