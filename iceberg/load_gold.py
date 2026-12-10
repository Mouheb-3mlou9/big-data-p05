#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
P05 - Import des sorties MapReduce (HDFS) vers les tables Apache Iceberg.

Spark SQL sert UNIQUEMENT d'integration : il lit les TSV produits par MR1/MR2/MR3
et les ecrit dans les tables p05.*. Aucun TF, DF, TF-IDF ni moyenne mensuelle
n'est recalcule ici.

Le chargement est REJOUABLE : avant d'ecrire un run, les lignes deja presentes
pour ce meme run_id sont supprimees. Relancer le script ne duplique donc pas les
donnees, il les remplace.

Usage (dans le conteneur spark) :
  spark-submit /project/iceberg/load_gold.py --run-id dev
  spark-submit /project/iceberg/load_gold.py --run-id dev --skip-silver
"""

import argparse
import re
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

TERMS_SCHEMA = StructType([
    StructField("parent_asin", StringType(), False),
    StructField("term", StringType(), False),
    StructField("tf_raw", LongType(), False),
    StructField("df", LongType(), False),
    StructField("n_products", LongType(), False),
    StructField("tfidf", DoubleType(), False),
])

MONTH_SCHEMA = StructType([
    StructField("parent_asin", StringType(), False),
    StructField("month", StringType(), False),
    StructField("n_reviews", LongType(), False),
    StructField("rating_sum", LongType(), False),
    StructField("rating_avg", DoubleType(), False),
    StructField("low", LongType(), False),
    StructField("neutral", LongType(), False),
    StructField("high", LongType(), False),
    StructField("frac_low", DoubleType(), False),
    StructField("frac_neutral", DoubleType(), False),
    StructField("frac_high", DoubleType(), False),
])

REVIEWS_SCHEMA = StructType([
    StructField("review_key", StringType(), False),
    StructField("parent_asin", StringType(), False),
    StructField("month", StringType(), False),
    StructField("rating", IntegerType(), False),
    StructField("token_count", IntegerType(), False),
    StructField("tokens", StringType(), False),
])


def read_tsv(spark, path, schema):
    """TSV brut. Aucune option de citation : la normalisation interdit le
    caractere " dans les tokens et les identifiants, donc le format est sans
    ambiguite (voir prep/nlp_config_v1.json)."""
    return (spark.read
            .option("sep", "\t")
            .schema(schema)
            .csv(path))


def load_run(spark, table, df, run_id):
    """Remplace le run s'il existe deja, puis ecrit les nouvelles lignes."""
    spark.sql("DELETE FROM %s WHERE run_id = '%s'" % (table, run_id))
    df.write.format("iceberg").mode("append").save(table)


def check(spark, table, run_id, expected):
    got = spark.table(table).where(F.col("run_id") == run_id).count()
    ok = got == expected
    print("[check] %-34s run=%-10s table=%-7d source=%-7d %s"
          % (table, run_id, got, expected, "OK" if ok else "ECHEC"))
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--gold", default="hdfs://hadoop:9000/p05/gold")
    ap.add_argument("--silver", default="hdfs://hadoop:9000/p05/silver")
    ap.add_argument("--skip-silver", action="store_true",
                    help="ne charger que les tables gold (MR2 et MR3)")
    args = ap.parse_args()
    # run_id sert dans un DELETE : on n'accepte que des identifiants simples.
    if not re.fullmatch(r"[A-Za-z0-9_]+", args.run_id):
        sys.exit("ERREUR : run_id invalide (lettres, chiffres et _ uniquement) : " + args.run_id)

    spark = (SparkSession.builder
             .appName("P05 - import Iceberg run=" + args.run_id)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    gold = args.gold.rstrip("/")
    silver = args.silver.rstrip("/")

    ok = True

    # --- MR2 : TF-IDF par produit -----------------------------------------
    terms = (read_tsv(spark, "%s/mr2_product_tfidf/run=%s" % (gold, args.run_id), TERMS_SCHEMA)
             .withColumn("run_id", F.lit(args.run_id)))
    n_terms = terms.count()
    load_run(spark, "p05.gold.product_terms", terms, args.run_id)
    print("[load] MR2 -> p05.gold.product_terms        %d lignes" % n_terms)

    # --- MR3 : tendances mensuelles ---------------------------------------
    months = (read_tsv(spark, "%s/mr3_product_month/run=%s" % (gold, args.run_id), MONTH_SCHEMA)
              .withColumn("run_id", F.lit(args.run_id)))
    n_months = months.count()
    load_run(spark, "p05.gold.product_month_metrics", months, args.run_id)
    print("[load] MR3 -> p05.gold.product_month_metrics %d lignes" % n_months)

    checks = [("p05.gold.product_terms", n_terms),
              ("p05.gold.product_month_metrics", n_months)]

    # --- SILVER : avis nettoyes (optionnel) -------------------------------
    if not args.skip_silver:
        path = "%s/tokens/run=%s" % (silver, args.run_id)
        reviews = read_tsv(spark, path, REVIEWS_SCHEMA)
        reviews = (reviews
                   .withColumn("tokens", F.split(F.col("tokens"), " "))
                   .withColumn("run_id", F.lit(args.run_id)))
        n_reviews = reviews.count()
        load_run(spark, "p05.silver.reviews", reviews, args.run_id)
        print("[load] SILVER -> p05.silver.reviews          %d lignes" % n_reviews)
        checks.append(("p05.silver.reviews", n_reviews))

    # --- Verification des comptes ----------------------------------------
    for table, expected in checks:
        ok = check(spark, table, args.run_id, expected) and ok

    spark.stop()
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
