# enrichissement des logs valides avec les referentiels + colonnes calculees
# schema de sortie decrit dans docs/schemas.md (section logs_enriched)

from pyspark.sql import functions as F

from dora.schemas import CORRUPT_COL, REF_KEYS

# colonnes techniques de la lecture, inutiles dans processed (event_date sert de partition a la place)
COLONNES_LECTURE = [CORRUPT_COL, "year", "month", "day"]


def verifier_cles_uniques(refs):
    # si une cle de referentiel est en double, la jointure duplique des logs sans rien dire
    # les referentiels font au plus 48 lignes, le controle ne coute rien
    for nom, cles in REF_KEYS.items():
        nb_doublons = refs[nom].groupBy(*cles).count().filter("count > 1").count()
        if nb_doublons > 0:
            raise ValueError(f"referentiel {nom} : {nb_doublons} cle(s) {cles} en double")


def enrich(valid_logs, refs):
    """jointures left en broadcast sur les 6 referentiels, meme nombre de lignes en sortie qu'en entree"""
    verifier_cles_uniques(refs)

    # on ne garde que les colonnes utiles de chaque referentiel, et on renomme les doublons de nom :
    # criticality existe dans applications et dans services, app_id/build_version dans deployments
    applications = refs["applications"].select("app_id", "app_name", "criticality", "tier", "runtime")
    teams = refs["teams"].select("team_id", "team_name", "domain")
    sla = refs["sla_contracts"].select("app_id", "sla_ms", "availability_target", "rto_minutes")
    services = refs["services"].select(
        "app_id", "service_name", "endpoint", "audience",
        F.col("criticality").alias("service_criticality"),
    )
    deployments = refs["deployments"].select("deployment_id", "strategy", "deployed_at")

    logs = valid_logs.drop(*[c for c in COLONNES_LECTURE if c in valid_logs.columns])

    # broadcast : les referentiels (48 lignes max) sont envoyes a chaque executeur,
    # les 900 000 logs ne sont pas shuffles. left join pour ne perdre aucune ligne de log
    # team_id est pris dans le log (et pas dans applications) : l'ecart eventuel est une alerte de qualite
    enriched = (
        logs.join(F.broadcast(applications), "app_id", "left")
        .join(F.broadcast(teams), "team_id", "left")
        .join(F.broadcast(sla), "app_id", "left")
        .join(F.broadcast(services), ["app_id", "service_name", "endpoint"], "left")
        .join(F.broadcast(deployments), "deployment_id", "left")
    )

    # les jointures font remonter les cles en tete : on remet les colonnes du log dans l'ordre d'origine
    colonnes_ref = [c for c in enriched.columns if c not in logs.columns]
    enriched = enriched.select(*logs.columns, *colonnes_ref)

    return ajouter_colonnes_calculees(enriched)


def ajouter_colonnes_calculees(df):
    statut = F.col("status_code")
    secondes_depuis_deploy = F.col("event_ts").cast("long") - F.col("deployed_at").cast("long")

    return (
        df.withColumn("is_server_error", statut.between(500, 599))
        .withColumn("is_client_error", statut.between(400, 499))
        # recalcul du depassement de SLA a partir du contrat, pour verifier le flag fourni
        .withColumn("sla_breach_calc", F.col("response_time_ms") > F.col("sla_ms"))
        .withColumn("sla_flag_mismatch", F.col("is_sla_breach") != F.col("sla_breach_calc"))
        # negatif quand l'evenement est avant le deploiement reference (~48 % des lignes du jeu fourni)
        .withColumn("minutes_since_deploy", secondes_depuis_deploy / 60.0)
        .withColumn("total_bytes", F.coalesce("bytes_in", F.lit(0)) + F.coalesce("bytes_out", F.lit(0)))
        # partition des tables agregees (kpi, incidents)
        .withColumn("event_month", F.date_format("event_date", "yyyy-MM"))
    )
