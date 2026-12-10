#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P05 - Export des tables Iceberg vers Parquet pour le dashboard Streamlit.

Aucun calcul analytique nouveau : les agrégats viennent des tables gold alimentées
par MR1/MR2/MR3. Seuls un filtre (Top-K par produit) et des jointures de
présentation sont faits ici.

Sorties (dashboard/data/, un dossier Parquet par jeu) :
  products.parquet : run, produit, titre, catégorie, avis, note moyenne, période
  terms.parquet    : run, produit, Top-K des termes par TF-IDF (départage alphabétique)
  monthly.parquet  : run, produit, mois, volume, note moyenne, parts, variation
  stars.parquet    : run, produit, note 1..5, nombre d'avis

Usage (dans le conteneur spark) :
  spark-submit /project/iceberg/export_dashboard.py --out /project/dashboard/data --topk 25
"""

import argparse
import os
import sys

from pyspark.sql import SparkSession

PRODUCTS_SQL = """
SELECT m.run_id,
       m.parent_asin,
       COALESCE(MAX(d.title), '(titre indisponible)')      AS title,
       COALESCE(MAX(d.main_category), '(non renseignée)')  AS main_category,
       CAST(SUM(m.n_reviews) AS INT)                      AS nb_reviews,
       ROUND(SUM(m.rating_sum) / SUM(m.n_reviews), 3)      AS rating_avg,
       MIN(m.month)                                       AS first_month,
       MAX(m.month)                                       AS last_month,
       CAST(COUNT(*) AS INT)                              AS nb_months
FROM p05.gold.product_month_metrics m
LEFT JOIN p05.gold.product_dim d ON d.parent_asin = m.parent_asin
GROUP BY m.run_id, m.parent_asin
"""

# Top-K par produit : ROW_NUMBER avec départage alphabétique => ordre stable et reproductible.
TERMS_SQL = """
SELECT run_id, parent_asin, CAST(rang AS INT) AS rank, term, tf_raw, df, n_products,
       ROUND(tfidf, 6) AS tfidf
FROM (
  SELECT run_id, parent_asin, term, tf_raw, df, n_products, tfidf,
         ROW_NUMBER() OVER (PARTITION BY run_id, parent_asin
                            ORDER BY tfidf DESC, term ASC) AS rang
  FROM p05.gold.product_terms
)
WHERE rang <= {topk}
"""

MONTHLY_SQL = """
SELECT run_id, parent_asin, month,
       CAST(n_reviews AS INT) AS n_reviews,
       ROUND(rating_avg, 3)   AS rating_avg,
       CAST(low AS INT) AS low, CAST(neutral AS INT) AS neutral, CAST(high AS INT) AS high,
       ROUND(frac_low, 4)     AS frac_low,
       ROUND(frac_neutral, 4) AS frac_neutral,
       ROUND(frac_high, 4)    AS frac_high,
       ROUND(rating_avg - LAG(rating_avg) OVER (PARTITION BY run_id, parent_asin
                                                ORDER BY month), 3) AS variation
FROM p05.gold.product_month_metrics
"""

STARS_SQL = """
SELECT run_id, parent_asin, CAST(rating AS INT) AS rating, CAST(COUNT(*) AS INT) AS n_reviews
FROM p05.silver.reviews
GROUP BY run_id, parent_asin, rating
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="/project/dashboard/data")
    ap.add_argument("--topk", type=int, default=25)
    args = ap.parse_args()
    if args.topk < 1:
        sys.exit("ERREUR : --topk doit etre >= 1")

    os.makedirs(args.out, exist_ok=True)
    out_dir = os.path.abspath(args.out)
    spark = SparkSession.builder.appName("P05 - export dashboard").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    jobs = [
        ("products", spark.sql(PRODUCTS_SQL)),
        ("terms", spark.sql(TERMS_SQL.format(topk=args.topk))),
        ("monthly", spark.sql(MONTHLY_SQL)),
        ("stars", spark.sql(STARS_SQL)),
    ]

    for name, df in jobs:
        n = df.count()
        if n == 0:
            sys.exit("ERREUR : export vide pour %s (tables Iceberg absentes ou run non charge)" % name)
        dest = os.path.join(out_dir, name + ".parquet")
        # Sans schéma explicite, Spark écrirait sur le FS par défaut (HDFS).
        # On force file:// sur un chemin ABSOLU : "file://dashboard/data" serait
        # interprété comme un hôte nommé "dashboard".
        uri = "file://" + dest
        # Un seul fichier Parquet par jeu : plus simple à relire côté Streamlit.
        df.coalesce(1).write.mode("overwrite").parquet(uri)
        files = [f for f in os.listdir(dest) if f.endswith(".parquet")]
        size = sum(os.path.getsize(os.path.join(dest, f)) for f in files)
        print("[export] %-9s %8d lignes  %7.1f Ko  (%d fichier(s))"
              % (name, n, size / 1024.0, len(files)))

    spark.stop()


if __name__ == "__main__":
    main()
