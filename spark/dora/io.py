# lecture des donnees brutes (logs) et des referentiels depuis hdfs

from pyspark.sql import functions as F

from dora.config import REFERENCES
from dora.schemas import CORRUPT_COL, LOGS_SCHEMA, REF_SCHEMAS, TIMESTAMP_FORMAT


def _lire_logs_csv(spark, chemin):
    return (
        spark.read.schema(LOGS_SCHEMA)
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COL)
        .option("timestampFormat", TIMESTAMP_FORMAT)
        .option("enforceSchema", False)
        .csv(chemin)
    )


def _filtre_dates(df, start, end):
    # filtre seulement sur year/month/day pour que spark ne lise que les dossiers utiles
    # (partition pruning, visible dans explain() : PartitionFilters)
    jour = F.concat_ws("-", "year", "month", "day")
    if start:
        df = df.filter(jour >= start)
    if end:
        df = df.filter(jour <= end)
    return df


def read_logs(spark, paths, start=None, end=None, with_samples=False):
    """start et end au format yyyy-MM-dd, None = pas de limite"""
    # colonne source : sert a departager les doublons (le jeu fourni passe avant le jeu de test)
    logs = _filtre_dates(_lire_logs_csv(spark, paths.raw_logs), start, end)
    logs = logs.withColumn("source", F.lit("application_logs"))

    if with_samples:
        # lignes invalides ajoutees pour tester les regles de qualite (dossier raw/quality_samples)
        samples = _filtre_dates(_lire_logs_csv(spark, paths.quality_samples), start, end)
        logs = logs.unionByName(samples.withColumn("source", F.lit("quality_samples")))

    # obligatoire : spark refuse une requete qui ne lit que _corrupt_record sur un csv brut,
    # et le df est relu plusieurs fois ensuite (qualite, enrichissement)
    return logs.cache()


def read_refs(spark, paths):
    refs = {}
    for nom in REFERENCES:
        refs[nom] = (
            spark.read.schema(REF_SCHEMAS[nom])
            .option("header", True)
            .option("timestampFormat", TIMESTAMP_FORMAT)
            .csv(paths.reference(nom))
        )
    return refs
