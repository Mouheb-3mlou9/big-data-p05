-- Q3 — Évolution mensuelle des notes et du volume d'avis d'un produit (F08, requête 3)
-- Paramètres : {{RUN_ID}}, {{PRODUIT}}, {{ANNEE_MIN}} ('AAAA-MM' de début, OBLIGATOIRE :
-- run_sql.sh refuse de lancer une requête s'il reste un marqueur).
-- Exécution : bash scripts/run_sql.sh sql/q3_monthly_trend.sql RUN_ID=dev PRODUIT=B08YBGCNHP ANNEE_MIN=2015-01
--
-- Un mois sans avis est ABSENT de la table : il n'apparaît pas en note 0.
-- Cette absence est normale et ne doit pas être lue comme une chute de satisfaction.
-- variation_vs_mois_precedent compare deux mois consécutifs réellement présents.

WITH serie AS (
  SELECT month,
         n_reviews,
         rating_avg,
         low,
         neutral,
         high,
         frac_low,
         frac_neutral,
         frac_high,
         LAG(rating_avg) OVER (ORDER BY month) AS note_mois_precedent
  FROM p05.gold.product_month_metrics
  WHERE run_id = '{{RUN_ID}}'
    AND parent_asin = '{{PRODUIT}}'
    AND month >= '{{ANNEE_MIN}}'
)
SELECT month,
       n_reviews,
       ROUND(rating_avg, 3) AS note_moyenne,
       low,
       neutral,
       high,
       ROUND(frac_low, 3) AS part_1_2,
       ROUND(frac_neutral, 3) AS part_3,
       ROUND(frac_high, 3) AS part_4_5,
       ROUND(rating_avg - note_mois_precedent, 3) AS variation_vs_mois_precedent,
       CASE WHEN n_reviews < 20 THEN 'effectif faible' ELSE 'ok' END AS avertissement
FROM serie
ORDER BY month;
