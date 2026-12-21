"""
Amazon Reviews Analytics — Groupe 2 (M2 ISIL)
Projet Big Data — PySpark

Script d'analyse reprenant les traitements principaux du notebook
notebooks/Amazon_Reviews_Group2.ipynb (Tasks 1 à 9).

Exécution :
    python src/analysis.py

Les chemins des fichiers de données doivent être adaptés à l'environnement.
"""

import os

from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, count, avg, round, when, percentile_approx,
    from_unixtime, to_date, date_format, year, lag, rank,
)

# ---------------------------------------------------------------
# 0. Configuration
# ---------------------------------------------------------------
REVIEWS_JSON = os.environ.get("REVIEWS_JSON", "/content/Electronics_sample.jsonl")
META_JSON = os.environ.get("META_JSON", "/content/meta_Electronics_clean.jsonl")
PARQUET_OUT = os.environ.get("PARQUET_OUT", "/content/reviews_clean.parquet")

spark = SparkSession.builder.appName("AmazonReviewsGroup2").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


# ---------------------------------------------------------------
# Task 1 — Chargement, exploration et qualité des données
# ---------------------------------------------------------------
def task1_load_and_clean():
    reviews = spark.read.json(REVIEWS_JSON)
    print("Lignes initiales :", reviews.count())
    print("Colonnes :", reviews.columns)

    reviews = reviews.withColumn(
        "review_date", to_date(from_unixtime(col("timestamp") / 1000))
    )

    reviews_clean = reviews.dropDuplicates()
    print("Lignes après nettoyage :", reviews_clean.count())

    reviews_clean.write.mode("overwrite").parquet(PARQUET_OUT)
    return reviews_clean


# ---------------------------------------------------------------
# Task 2 — Sélection, filtrage et tri avancés
# ---------------------------------------------------------------
def task2_filters(reviews_clean):
    positifs = reviews_clean.filter(col("rating") >= 4)
    negatifs = reviews_clean.filter(col("rating") <= 2)
    utiles = reviews_clean.filter(col("helpful_vote") >= 10)
    periode = reviews_clean.filter(
        (col("review_date") >= "2020-01-01") & (col("review_date") <= "2023-12-31")
    )
    print("Avis positifs :", positifs.count())
    print("Avis négatifs :", negatifs.count())
    print("Avis utiles (>= 10 votes) :", utiles.count())
    print("Avis 2020-2023 :", periode.count())
    return positifs, negatifs, utiles, periode


# ---------------------------------------------------------------
# Task 3 — Agrégations multidimensionnelles
# ---------------------------------------------------------------
def task3_aggregations(reviews_clean):
    satisfaction = reviews_clean.groupBy("parent_asin").agg(
        count("*").alias("nombre_avis"),
        round(avg("rating"), 2).alias("note_moyenne"),
        round(100 * avg(when(col("rating") >= 4, 1).otherwise(0)), 2).alias("pct_positifs"),
        round(100 * avg(when(col("rating") <= 2, 1).otherwise(0)), 2).alias("pct_negatifs"),
        round(100 * avg(when(col("rating") == 3, 1).otherwise(0)), 2).alias("pct_neutres"),
        percentile_approx("rating", 0.5).alias("mediane"),
    )

    globaux = reviews_clean.agg(
        count("*").alias("total_avis"),
        round(avg("rating"), 2).alias("note_moyenne"),
        percentile_approx("rating", 0.5).alias("mediane"),
    )
    globaux.show()
    return satisfaction


# ---------------------------------------------------------------
# Task 4 — Jointures et enrichissement des données
# ---------------------------------------------------------------
def task4_join(reviews_clean, meta_path):
    metadata = spark.read.json(meta_path).select(
        "parent_asin",
        "title",              # nom réel dans le JSON nettoyé
        "price",
        "average_rating",
        "rating_number",
        "main_category",
    )
    # Renommer pour rester cohérent avec le README
    metadata = metadata.withColumnRenamed("title", "product_title")
    enriched = reviews_clean.join(metadata, on="parent_asin", how="inner")
    print("Lignes après jointure INNER :", enriched.count())
    return enriched


# ---------------------------------------------------------------
# Task 5 — Spark SQL
# ---------------------------------------------------------------
def task5_sql(enriched):
    enriched.createOrReplaceTempView("amazon_reviews")
    spark.sql("""
        SELECT parent_asin,
               COUNT(*) AS nb_reviews,
               ROUND(AVG(rating), 2) AS avg_rating
        FROM amazon_reviews
        GROUP BY parent_asin
        HAVING COUNT(*) >= 20
        ORDER BY avg_rating DESC
        LIMIT 10
    """).show()


# ---------------------------------------------------------------
# Task 6 — Analyse temporelle
# ---------------------------------------------------------------
def task6_temporal(reviews_clean):
    monthly = (
        reviews_clean
        .withColumn("year_month", date_format(col("review_date"), "yyyy-MM"))
        .groupBy("year_month")
        .agg(
            count("*").alias("nb_avis"),
            round(avg("rating"), 2).alias("note_moyenne"),
            round(100 * avg(when(col("rating") <= 2, 1).otherwise(0)), 2).alias("taux_negatifs"),
        )
        .orderBy("year_month")
    )
    monthly.show(20)
    return monthly


# ---------------------------------------------------------------
# Task 7 — Fonctions de fenêtre
# ---------------------------------------------------------------
def task7_windows(reviews_clean):
    # Classement des produits (>= 20 avis)
    prod_stats = (
        reviews_clean
        .groupBy("parent_asin")
        .agg(
            count("*").alias("nb_avis"),
            round(avg("rating"), 2).alias("note_moyenne"),
        )
        .filter(col("nb_avis") >= 20)
    )
    w_rank = Window.orderBy(col("note_moyenne").desc(), col("nb_avis").desc())
    classement = prod_stats.withColumn("rang", rank().over(w_rank))
    classement.show(10)

    # Variation mensuelle (lag) et moyenne mobile sur 3 périodes
    monthly = (
        reviews_clean
        .withColumn("year_month", date_format(col("review_date"), "yyyy-MM"))
        .groupBy("year_month")
        .agg(
            count("*").alias("nb_avis"),
            round(avg("rating"), 2).alias("note_moyenne"),
        )
        .orderBy("year_month")
    )
    w_prev = Window.orderBy("year_month")
    w_mobile = Window.orderBy("year_month").rowsBetween(-2, 0)

    variation = (
        monthly
        .withColumn(
            "variation",
            round(col("note_moyenne") - lag("note_moyenne", 1).over(w_prev), 2),
        )
        .withColumn(
            "moyenne_mobile",
            round(avg("note_moyenne").over(w_mobile), 2),
        )
    )
    variation.show(10)
    return classement


# ---------------------------------------------------------------
# Task 9 — Analyse spécialisée de la satisfaction client
# ---------------------------------------------------------------
def task9_satisfaction(reviews_clean):
    annual = (
        reviews_clean
        .withColumn("annee", year(col("review_date")))
        .groupBy("parent_asin", "annee")
        .agg(
            count("*").alias("nb_avis"),
            round(avg("rating"), 2).alias("note_moyenne"),
            round(100 * avg(when(col("rating") <= 2, 1).otherwise(0)), 2).alias("taux_negatifs"),
        )
        .filter(col("nb_avis") >= 5)
    )

    w = Window.partitionBy("parent_asin").orderBy("annee")
    transitions = (
        annual
        .withColumn("note_precedente", lag("note_moyenne", 1).over(w))
        .withColumn("taux_neg_precedent", lag("taux_negatifs", 1).over(w))
    )

    degradations = transitions.filter(
        (col("note_moyenne") < col("note_precedente"))
        & (col("taux_negatifs") > col("taux_neg_precedent"))
        & (col("nb_avis") >= 10)
    )
    print("Périodes de dégradation détectées :", degradations.count())
    degradations.show(10)
    return degradations


# ---------------------------------------------------------------
# Point d'entrée
# ---------------------------------------------------------------
def main():
    reviews_clean = task1_load_and_clean()
    task2_filters(reviews_clean)
    task3_aggregations(reviews_clean)

    if os.path.exists(META_JSON):
        enriched = task4_join(reviews_clean, META_JSON)
        task5_sql(enriched)
    else:
        print("Métadonnées introuvables, Tasks 4–5 ignorées :", META_JSON)

    task6_temporal(reviews_clean)
    task7_windows(reviews_clean)
    task9_satisfaction(reviews_clean)

    spark.stop()


if __name__ == "__main__":
    main()
