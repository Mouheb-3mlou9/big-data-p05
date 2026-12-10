#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P05 - Chargement de la dimension produits (titres lisibles) dans p05.gold.product_dim.

Source : data/prep/meta/product_dim.tsv (issu de meta_Appliances.jsonl.gz).
Rejouable : les lignes du run_id sont supprimées avant écriture.

Usage (dans le conteneur spark) :
  spark-submit /project/iceberg/load_dim.py --run-id meta_2023
"""

import argparse
import re
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

DIM_SCHEMA = StructType([
    StructField("parent_asin", StringType(), False),
    StructField("title", StringType(), True),
    StructField("main_category", StringType(), True),
])

TABLE = "p05.gold.product_dim"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="meta_2023")
    ap.add_argument("--path", default="hdfs://hadoop:9000/p05/silver/product_dim/product_dim.tsv")
    args = ap.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_]+", args.run_id):
        sys.exit("ERREUR : run_id invalide (lettres, chiffres et _ uniquement) : " + args.run_id)

    spark = (SparkSession.builder
             .appName("P05 - import dimension produits")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    dim = (spark.read.option("sep", "\t").option("nullValue", "")
           .schema(DIM_SCHEMA)
           .csv(args.path)
           .withColumn("run_id", F.lit(args.run_id)))

    n_source = dim.count()
    spark.sql("DELETE FROM %s WHERE run_id = '%s'" % (TABLE, args.run_id))
    dim.write.format("iceberg").mode("append").save(TABLE)

    n_table = spark.table(TABLE).where(F.col("run_id") == args.run_id).count()
    print("[load] product_dim run=%s : source=%d table=%d -> %s"
          % (args.run_id, n_source, n_table, "OK" if n_source == n_table else "ECHEC"))

    # Couverture : combien de produits de chaque run ont un titre ?
    coverage = spark.sql("""
        SELECT t.run_id,
               COUNT(DISTINCT t.parent_asin) AS produits,
               COUNT(DISTINCT CASE WHEN d.parent_asin IS NOT NULL THEN t.parent_asin END) AS avec_titre
        FROM p05.gold.product_terms t
        LEFT JOIN p05.gold.product_dim d ON d.parent_asin = t.parent_asin
        GROUP BY t.run_id
        ORDER BY t.run_id
    """).collect()
    for row in coverage:
        print("[join] run=%s produits=%d avec_titre=%d" % (row["run_id"], row["produits"], row["avec_titre"]))

    spark.stop()
    sys.exit(0 if n_source == n_table else 1)


if __name__ == "__main__":
    main()
