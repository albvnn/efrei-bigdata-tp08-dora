# preparation des fichiers TSV charges dans HBase par scripts/04_load_hbase.sh (ImportTsv)
# modele des tables dans docs/hbase_modele.md
#
# HBase ne recoit pas une copie des logs : seulement ce qui sert un acces rapide
#   - incidents   : tous les incidents (quelques centaines de lignes)
#   - app_status  : 1 ligne par appli (dernier evenement + kpi du dernier jour)
#   - app_events  : WARN, ERROR et depassements SLA des 7 derniers jours
#   - requests    : requetes des 7 derniers jours, colonnes minimales
#   - sla_recent  : 1 ligne par heure et par appli sur les 7 derniers jours
# "7 derniers jours" = avant la derniere date du jeu (max event_date), pas avant aujourd'hui :
# les donnees s'arretent au 28/02/2026.
#
# chaque ligne garde le lien vers la donnee complete (hdfs_path ou hive_partition).

from pyspark.sql import Window
from pyspark.sql import functions as F

NB_JOURS_RECENTS = 7

# reverse_ts = 9999999999 - epoch en secondes, sur 10 chiffres : le plus recent a la plus petite cle,
# donc il sort en premier au scan
REVERSE_BASE = 9999999999

FORMAT_TS = "yyyy-MM-dd'T'HH:mm:ss"

# colonnes ecrites dans chaque TSV, apres la rowkey, dans cet ordre.
# scripts/04_load_hbase.sh doit reprendre exactement le meme ordre dans -Dimporttsv.columns
HBASE_COLUMNS = {
    "incidents": ("i", [
        "app_id", "team_id", "start_ts", "end_ts", "duration_h", "detection", "nb_events", "error_rate",
        "p95_rt", "sla_ms", "top_error_code", "top_dependency", "build_version", "deployment_id", "priority", "hdfs_path",
    ]),
    "app_status": ("s", [
        "last_event_ts", "last_severity", "last_status_code", "last_build_version", "kpi_date", "nb_events",
        "error_rate", "p95_rt", "sla_breach_rate", "availability", "availability_ok", "run_id", "hive_partition",
    ]),
    "app_events": ("e", [
        "event_ts", "severity", "status_code", "response_time_ms", "sla_ms", "is_sla_breach", "error_code",
        "dependency", "endpoint", "request_id", "build_version", "hdfs_path",
    ]),
    "requests": ("r", [
        "event_id", "event_ts", "app_id", "endpoint", "status_code", "response_time_ms", "severity",
        "error_code", "trace_id", "hdfs_path",
    ]),
    "sla_recent": ("m", [
        "hour_ts", "app_id", "team_id", "nb_events", "nb_sla_breach", "sla_breach_rate", "p95_rt", "sla_ms",
        "hive_partition",
    ]),
}


def _reverse(ts_col):
    return F.lpad((F.lit(REVERSE_BASE) - F.unix_timestamp(ts_col)).cast("string"), 10, "0")


def _hdfs_path(paths, date_col="event_date"):
    # dossier de la partition logs_enriched qui contient la ligne
    return F.concat(F.lit(f"{paths.logs_enriched}/event_date="), F.col(date_col).cast("string"))


def _ts(col):
    return F.date_format(col, FORMAT_TS)


def _taux(col):
    return F.round(col, 4)


def export_incidents(incidents):
    return incidents.select(
        F.col("incident_id").alias("rowkey"),
        "app_id", "team_id",
        _ts("start_ts").alias("start_ts"),
        _ts("end_ts").alias("end_ts"),
        "duration_h", "detection", "nb_events",
        _taux(F.col("error_rate")).alias("error_rate"),
        "p95_rt", "sla_ms", "top_error_code", "top_dependency", "build_version", "deployment_id",
        "priority", "hdfs_path",
    )


def export_app_status(enriched, kpi_app, run_id):
    # dernier evenement connu de chaque appli
    dernier = Window.partitionBy("app_id").orderBy(F.col("event_ts").desc(), F.col("event_id").desc())
    derniers_events = (
        enriched.withColumn("rang", F.row_number().over(dernier))
        .filter("rang = 1")
        .select(
            "app_id",
            _ts("event_ts").alias("last_event_ts"),
            F.col("severity").alias("last_severity"),
            F.col("status_code").alias("last_status_code"),
            F.col("build_version").alias("last_build_version"),
        )
    )

    # kpi du dernier jour de chaque appli
    dernier_jour = Window.partitionBy("app_id").orderBy(F.col("event_date").desc())
    derniers_kpi = (
        kpi_app.withColumn("rang", F.row_number().over(dernier_jour))
        .filter("rang = 1")
        .select(
            "app_id",
            F.col("event_date").cast("string").alias("kpi_date"),
            "nb_events",
            _taux(F.col("error_rate")).alias("error_rate"),
            "p95_rt",
            _taux(F.col("sla_breach_rate")).alias("sla_breach_rate"),
            F.round("availability", 2).alias("availability"),
            "availability_ok",
            F.concat(F.lit("dora.kpi_app_daily/event_month="), F.col("event_month")).alias("hive_partition"),
        )
    )

    return derniers_events.join(derniers_kpi, "app_id", "left").select(
        F.col("app_id").alias("rowkey"),
        "last_event_ts", "last_severity", "last_status_code", "last_build_version", "kpi_date", "nb_events",
        "error_rate", "p95_rt", "sla_breach_rate", "availability", "availability_ok",
        F.lit(run_id).cast("string").alias("run_id"),
        "hive_partition",
    )


def export_app_events(recents, paths):
    # seulement les evenements qui interessent un exploitant : WARN, ERROR ou SLA depasse
    utiles = recents.filter(
        F.col("severity").isin("WARN", "ERROR") | F.coalesce(F.col("sla_breach_calc"), F.lit(False))
    )
    return utiles.select(
        F.concat_ws("#", "app_id", _reverse("event_ts"), "event_id").alias("rowkey"),
        _ts("event_ts").alias("event_ts"),
        "severity", "status_code", "response_time_ms", "sla_ms", "is_sla_breach", "error_code",
        "dependency", "endpoint", "request_id", "build_version",
        _hdfs_path(paths).alias("hdfs_path"),
    )


def export_requests(recents, paths):
    return recents.filter(F.col("request_id").isNotNull()).select(
        F.col("request_id").alias("rowkey"),
        "event_id",
        _ts("event_ts").alias("event_ts"),
        "app_id", "endpoint", "status_code", "response_time_ms", "severity", "error_code", "trace_id",
        _hdfs_path(paths).alias("hdfs_path"),
    )


def export_sla_recent(recents):
    par_heure = recents.groupBy(
        F.date_trunc("hour", "event_ts").alias("hour"), "app_id", "team_id", "event_date"
    ).agg(
        F.count("*").alias("nb_events"),
        F.sum(F.coalesce(F.col("sla_breach_calc"), F.lit(False)).cast("int")).cast("long").alias("nb_sla_breach"),
        F.percentile_approx("response_time_ms", 0.95).alias("p95_rt"),
        F.max("sla_ms").alias("sla_ms"),
    )
    return par_heure.select(
        F.concat_ws("#", _reverse("hour"), "app_id").alias("rowkey"),
        _ts("hour").alias("hour_ts"),
        "app_id", "team_id", "nb_events", "nb_sla_breach",
        _taux(F.col("nb_sla_breach") / F.col("nb_events")).alias("sla_breach_rate"),
        "p95_rt", "sla_ms",
        F.concat(F.lit("dora.logs_enriched/event_date="), F.col("event_date").cast("string")).alias("hive_partition"),
    )


def ecrire_tsv(df, chemin):
    # TSV sans en-tete (ImportTsv prend chaque ligne telle quelle), null ecrit comme champ vide
    # un seul fichier par table : au plus quelques dizaines de milliers de lignes
    (
        df.coalesce(1)
        .write.mode("overwrite")
        .option("sep", "\t")
        .option("header", False)
        .option("nullValue", "")
        .option("emptyValue", "")
        .csv(chemin)
    )


def export_for_hbase(enriched, incidents, kpi_app, paths, run_id=None):
    """ecrit un TSV par table hbase dans processed/hbase_export/<table>/, renvoie le nb de lignes par table"""
    dernier_jour = enriched.agg(F.max("event_date")).first()[0]
    if dernier_jour is None:
        print("export hbase : aucune ligne, rien a exporter")
        return {table: 0 for table in HBASE_COLUMNS}

    debut = F.date_sub(F.lit(dernier_jour), NB_JOURS_RECENTS - 1)
    recents = enriched.filter(F.col("event_date") >= debut)
    print(f"export hbase : fenetre recente du {dernier_jour} moins {NB_JOURS_RECENTS - 1} jours au {dernier_jour}")

    exports = {
        "incidents": export_incidents(incidents),
        "app_status": export_app_status(enriched, kpi_app, run_id),
        "app_events": export_app_events(recents, paths),
        "requests": export_requests(recents, paths),
        "sla_recent": export_sla_recent(recents),
    }

    compteurs = {}
    for table, df in exports.items():
        famille, colonnes = HBASE_COLUMNS[table]
        # garde-fou : l'ordre des colonnes doit correspondre a celui du script ImportTsv
        attendu = ["rowkey"] + colonnes
        if df.columns != attendu:
            raise RuntimeError(f"export hbase {table} : colonnes {df.columns}, attendu {attendu}")
        df = df.cache()
        ecrire_tsv(df, paths.hbase_export(table))
        compteurs[table] = df.count()
        df.unpersist()
        print(f"export hbase {table} : {compteurs[table]} lignes -> {paths.hbase_export(table)}")
    return compteurs
