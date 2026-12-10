# metriques dora par application (schemas de sortie dans docs/schemas.md)
#
# calcul sur toute la periode et pas par mois : les 48 deploiements sont tous entre le 05/01 et le 20/01/2026,
# un calcul mensuel serait vide en decembre et en fevrier
#  - deployment frequency : nb de deploiements par semaine, sur la fenetre de deploiement (1er -> dernier)
#  - change failure rate  : part des deploiements suivis d'un incident de l'appli dans les 24 h
#  - mttr                 : duree moyenne des incidents. les incidents "jour" durent 24 h par construction,
#                           donc on donne aussi le mttr des seuls incidents horaires
#  - lead time            : pas calculable, le jeu n'a pas de date de commit
# en plus, le detail par deploiement (dora_deployments) : taux de 5xx 24 h avant / 24 h apres,
# pour comparer les strategies (blue_green, rolling, canary)

from pyspark.sql import functions as F


def _fenetre():
    # fonction et pas constante : F.expr a besoin d'une session spark deja demarree
    return F.expr("INTERVAL 24 HOURS")


def impact_deploiements(enriched, incidents, refs):
    """une ligne par deploiement : incident dans les 24 h, taux de 5xx avant / apres"""
    deps = refs["deployments"].select("deployment_id", "app_id", "build_version", "deployed_at", "strategy")

    # logs de l'appli dans les 24 h avant et apres chaque deploiement (48 deploiements : broadcast)
    autour = (
        enriched.select("app_id", "event_ts", "is_server_error")
        .join(
            F.broadcast(deps.select("deployment_id", F.col("app_id").alias("dep_app"), "deployed_at")),
            (F.col("app_id") == F.col("dep_app"))
            & (F.col("event_ts") >= F.col("deployed_at") - _fenetre())
            & (F.col("event_ts") < F.col("deployed_at") + _fenetre()),
        )
        .withColumn("apres", F.col("event_ts") >= F.col("deployed_at"))
        .groupBy("deployment_id")
        .agg(
            F.sum((~F.col("apres")).cast("int")).cast("long").alias("nb_events_before"),
            F.sum(F.col("apres").cast("int")).cast("long").alias("nb_events_after"),
            F.avg(F.when(~F.col("apres"), F.col("is_server_error").cast("int"))).alias("error_rate_before"),
            F.avg(F.when(F.col("apres"), F.col("is_server_error").cast("int"))).alias("error_rate_after"),
        )
    )

    # echec = un incident de l'appli commence dans les 24 h qui suivent le deploiement
    debuts = incidents.select(F.col("app_id").alias("inc_app"), "start_ts", "incident_id")
    echecs = (
        deps.join(
            debuts,
            (F.col("app_id") == F.col("inc_app"))
            & (F.col("start_ts") >= F.col("deployed_at"))
            & (F.col("start_ts") < F.col("deployed_at") + _fenetre()),
        )
        .groupBy("deployment_id")
        .agg(F.count("*").alias("nb_incidents_24h"), F.min("incident_id").alias("first_incident_id"))
    )

    return (
        deps.join(autour, "deployment_id", "left")
        .join(echecs, "deployment_id", "left")
        .withColumn("nb_incidents_24h", F.coalesce("nb_incidents_24h", F.lit(0)).cast("long"))
        .withColumn("is_failed", F.col("nb_incidents_24h") > 0)
        .withColumn("error_rate_delta", F.col("error_rate_after") - F.col("error_rate_before"))
    )


def dora_metrics(enriched, incidents, refs, deploiements=None):
    if deploiements is None:
        deploiements = impact_deploiements(enriched, incidents, refs)

    # fenetre de deploiement commune a toutes les applis (05/01 -> 20/01 = 15 jours), au moins 1 semaine
    bornes = deploiements.agg(F.min("deployed_at").alias("debut"), F.max("deployed_at").alias("fin"))
    semaines = F.greatest(
        (F.col("fin").cast("long") - F.col("debut").cast("long")) / (7 * 86400.0), F.lit(1.0)
    )

    par_app = deploiements.groupBy("app_id").agg(
        F.count("*").alias("nb_deployments"),
        F.sum(F.col("is_failed").cast("int")).cast("long").alias("nb_failed_deployments"),
        # strategies melangees selon les deploiements : on garde le nombre de chacune
        F.sum((F.col("strategy") == "blue_green").cast("int")).cast("long").alias("nb_blue_green"),
        F.sum((F.col("strategy") == "rolling").cast("int")).cast("long").alias("nb_rolling"),
        F.sum((F.col("strategy") == "canary").cast("int")).cast("long").alias("nb_canary"),
        F.avg("error_rate_before").alias("error_rate_before_deploy"),
        F.avg("error_rate_after").alias("error_rate_after_deploy"),
    )

    restauration = incidents.groupBy("app_id").agg(
        F.count("*").alias("nb_incidents"),
        F.avg("duration_h").alias("mttr_hours"),
        F.avg(F.when(F.col("detection") == "heure", F.col("duration_h"))).alias("mttr_hours_hourly"),
    )

    apps = refs["applications"].select("app_id", "team_id", "criticality")

    return (
        apps.join(par_app, "app_id", "left")
        .join(restauration, "app_id", "left")
        .crossJoin(F.broadcast(bornes))
        .withColumn("deploy_freq_per_week", F.col("nb_deployments") / semaines)
        .withColumn(
            "change_failure_rate",
            F.when(F.col("nb_deployments") > 0, F.col("nb_failed_deployments") / F.col("nb_deployments")),
        )
        .withColumn("nb_incidents", F.coalesce("nb_incidents", F.lit(0)).cast("long"))
        .select(
            "app_id", "team_id", "criticality",
            "nb_deployments", "nb_blue_green", "nb_rolling", "nb_canary", "deploy_freq_per_week",
            "nb_failed_deployments", "change_failure_rate",
            "nb_incidents", "mttr_hours", "mttr_hours_hourly",
            "error_rate_before_deploy", "error_rate_after_deploy",
        )
    )


def par_strategie(deploiements):
    # resume affiche dans le log du run (et repris dans l'analyse)
    return (
        deploiements.groupBy("strategy")
        .agg(
            F.count("*").alias("nb_deployments"),
            F.avg(F.col("is_failed").cast("int")).alias("change_failure_rate"),
            F.avg("error_rate_before").alias("error_rate_before"),
            F.avg("error_rate_after").alias("error_rate_after"),
        )
        .orderBy("strategy")
    )


def write_dora(dora, deploiements, paths):
    # 12 et 48 lignes : un seul fichier chacun, pas de partition
    dora.coalesce(1).write.mode("overwrite").parquet(paths.dora_metrics)
    deploiements.coalesce(1).write.mode("overwrite").parquet(paths.dora_deployments)
