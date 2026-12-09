# detection des incidents sur les logs enrichis (schema de sortie dans docs/schemas.md)
#
# pas de seuil fixe par rapport au SLA : le p95 vaut ~3x sla_ms pour toutes les applis,
# toutes les heures seraient en incident. on compare chaque appli a sa propre baseline
# (moyenne et ecart-type sur toute la periode), a deux niveaux :
#  - heure : ~35 appels par heure et par appli, donc des taux tres bruites. seuil a 3 sigma
#    et 20 appels minimum, ca ne garde que les heures vraiment hors norme (~130 sur 25 920)
#  - jour : les pics connus (payment-api les 7 et 17, billing-worker les 13 et 23) sont
#    etales sur toute la journee (+2,5 points de 5xx), aucune heure seule ne passe 3 sigma.
#    sur 24 h le bruit se lisse, un seuil a 2 sigma les retrouve
# une heure anormale dans un jour deja anormal n'est pas comptee deux fois : le jour l'englobe

from pyspark.sql import Window
from pyspark.sql import functions as F

SEUIL_HEURE = 3.0
SEUIL_JOUR = 2.0
MIN_EVENTS_HEURE = 20

PRIORITES = {"critical": "P1", "high": "P2"}


def stats_horaires(enriched):
    return enriched.groupBy("app_id", F.date_trunc("hour", "event_ts").alias("hour_ts")).agg(
        F.count("*").alias("nb_events"),
        F.avg(F.col("is_server_error").cast("int")).alias("error_rate"),
        F.percentile_approx("response_time_ms", 0.95).alias("p95_rt"),
        F.sum((F.col("severity") == "ERROR").cast("int")).alias("nb_error_logs"),
    )


def stats_journalieres(enriched):
    return enriched.groupBy("app_id", "event_date").agg(
        F.avg(F.col("is_server_error").cast("int")).alias("error_rate"),
        F.percentile_approx("response_time_ms", 0.95).alias("p95_rt"),
    )


def _au_dessus_baseline(df, colonne, seuil):
    # baseline de l'appli sur toute la periode : moyenne + seuil x ecart-type
    w = Window.partitionBy("app_id")
    return F.col(colonne) > F.avg(colonne).over(w) + seuil * F.stddev(colonne).over(w)


def heures_anormales(horaire):
    anormal = _au_dessus_baseline(horaire, "error_rate", SEUIL_HEURE) | _au_dessus_baseline(
        horaire, "p95_rt", SEUIL_HEURE
    )
    # la baseline est calculee sur toutes les heures, le filtre du minimum d'appels vient apres
    return horaire.withColumn("anormal", anormal).filter(
        F.col("anormal") & (F.col("nb_events") >= MIN_EVENTS_HEURE)
    )


def jours_anormaux(journalier):
    anormal = _au_dessus_baseline(journalier, "error_rate", SEUIL_JOUR) | _au_dessus_baseline(
        journalier, "p95_rt", SEUIL_JOUR
    )
    # spark refuse une fonction de fenetre directement dans un filter : on passe par une colonne
    return journalier.withColumn("anormal", anormal).filter("anormal").select("app_id", "event_date")


def fenetres_horaires(heures):
    # gaps-and-islands : sur des heures consecutives, (numero d'heure - row_number) est constant
    w = Window.partitionBy("app_id").orderBy("hour_ts")
    numero_heure = (F.unix_timestamp("hour_ts") / 3600).cast("long")
    return (
        heures.withColumn("ilot", numero_heure - F.row_number().over(w))
        .groupBy("app_id", "ilot")
        .agg(F.min("hour_ts").alias("start_ts"), F.max("hour_ts").alias("derniere_heure"), F.count("*").alias("duration_h"))
        .select(
            "app_id",
            "start_ts",
            # fin exclusive : debut de l'heure qui suit la derniere heure anormale
            (F.col("derniere_heure") + F.expr("INTERVAL 1 HOUR")).alias("end_ts"),
            F.col("duration_h").cast("int").alias("duration_h"),
            F.lit("heure").alias("detection"),
        )
    )


def fenetres_journalieres(jours):
    return jours.select(
        "app_id",
        F.col("event_date").cast("timestamp").alias("start_ts"),
        F.date_add("event_date", 1).cast("timestamp").alias("end_ts"),
        F.lit(24).alias("duration_h"),
        F.lit("jour").alias("detection"),
    )


def detect_incidents(enriched, paths):
    jours = jours_anormaux(stats_journalieres(enriched))
    heures = fenetres_horaires(heures_anormales(stats_horaires(enriched)))

    # les fenetres horaires qui commencent dans un jour deja anormal sont absorbees par le jour
    heures = heures.join(
        F.broadcast(jours),
        (heures["app_id"] == jours["app_id"]) & (F.to_date(heures["start_ts"]) == jours["event_date"]),
        "left_anti",
    )
    fenetres = heures.unionByName(fenetres_journalieres(jours))

    # quelques centaines de fenetres : jointure par intervalle en broadcast sur les logs
    logs = enriched.alias("l").join(
        F.broadcast(fenetres.alias("f")),
        (F.col("l.app_id") == F.col("f.app_id"))
        & (F.col("l.event_ts") >= F.col("f.start_ts"))
        & (F.col("l.event_ts") < F.col("f.end_ts")),
    )

    serveur = F.col("is_server_error")
    incidents = logs.groupBy("f.app_id", "f.start_ts", "f.end_ts", "f.duration_h", "f.detection").agg(
        F.max("team_id").alias("team_id"),
        F.count("*").alias("nb_events"),
        F.avg(serveur.cast("int")).alias("error_rate"),
        F.percentile_approx("response_time_ms", 0.95).alias("p95_rt"),
        F.sum((F.col("severity") == "ERROR").cast("int")).cast("long").alias("nb_error_logs"),
        F.max("sla_ms").alias("sla_ms"),
        # mode ignore les null : code d'erreur et dependance les plus frequents parmi les 5xx
        F.mode(F.when(serveur, F.col("error_code"))).alias("top_error_code"),
        F.mode(F.when(serveur, F.col("dependency"))).alias("top_dependency"),
        # version deployee la plus presente pendant l'incident
        F.mode("build_version").alias("build_version"),
        F.mode("deployment_id").alias("deployment_id"),
        F.max("criticality").alias("criticality"),
    )

    priorite = F.lit("P3")
    for criticite, code in reversed(PRIORITES.items()):
        priorite = F.when(F.col("criticality") == criticite, code).otherwise(priorite)

    return incidents.select(
        F.concat(F.lit("INC-"), "app_id", F.lit("-"), F.date_format("start_ts", "yyyyMMddHH")).alias("incident_id"),
        "app_id", "team_id", "start_ts", "end_ts", "duration_h", "detection",
        "nb_events", "error_rate", "p95_rt", "nb_error_logs", "sla_ms",
        "top_error_code", "top_dependency", "build_version", "deployment_id",
        priorite.alias("priority"),
        # partition logs_enriched du debut de l'incident, pour retrouver les logs bruts depuis hbase
        F.concat(F.lit(paths.logs_enriched + "/event_date="), F.date_format("start_ts", "yyyy-MM-dd")).alias("hdfs_path"),
        F.date_format("start_ts", "yyyy-MM").alias("event_month"),
    )


def write_incidents(incidents, paths):
    # quelques centaines de lignes : un fichier par mois
    incidents.coalesce(1).write.mode("overwrite").partitionBy("event_month").parquet(paths.incidents)
