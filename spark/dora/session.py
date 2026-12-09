# creation de la SparkSession avec les reglages du projet (detail dans docs/partitionnement.md, section performance)
# le master n'est pas fixe ici : il vient de spark-submit --master (local[*] sur docker, yarn sur le cluster)

import os

from pyspark.sql import SparkSession

# 200 par defaut, beaucoup trop pour 900 000 lignes : surtout des taches vides et des petits fichiers
# sur le cluster on peut monter avec SHUFFLE_PARTITIONS=48 (ou plus) sans toucher au code
SHUFFLE_PARTITIONS = int(os.environ.get("SHUFFLE_PARTITIONS", "24"))


def build_spark(app_name: str) -> SparkSession:
    spark = (
        SparkSession.builder.appName(app_name)
        # nombre de partitions apres un shuffle (groupBy, join non broadcast, repartition sans argument)
        .config("spark.sql.shuffle.partitions", str(SHUFFLE_PARTITIONS))
        # AQE : apres un shuffle, spark regroupe les partitions trop petites et peut passer une jointure en broadcast
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        # overwrite d'une table partitionnee : on ne remplace que les partitions ecrites par le run
        # sans ca, relancer un seul jour (--start-date/--end-date) effacerait tous les autres jours
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # compression parquet : snappy, rapide a lire et a ecrire, lu nativement par hive
        .config("spark.sql.parquet.compression.codec", "snappy")
        # garder year/month/day en chaine ("01" et pas 1), comme dans les partitions hive
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        # date invalide (ex 2026-13-45) : NULL / _corrupt_record au lieu d'une exception qui fait planter le job
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        # tous les timestamps sont lus et ecrits en UTC, pas dans le fuseau de la machine
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
