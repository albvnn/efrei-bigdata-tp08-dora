# kpis journaliers calcules sur les logs enrichis (schemas de sortie dans docs/schemas.md)
#  - kpi_app_daily : une ligne par jour et par application

from pyspark.sql import functions as F


def _taux(numerateur, denominateur):
    # division protegee : null plutot qu'une erreur si le denominateur vaut 0
    return F.when(F.col(denominateur) > 0, F.col(numerateur) / F.col(denominateur))


def kpi_app_daily(enriched):
    rt = F.col("response_time_ms")

    kpi = enriched.groupBy("event_date", "event_month", "app_id", "team_id").agg(
        F.count("*").alias("nb_events"),
        F.sum(F.col("is_server_error").cast("int")).alias("nb_5xx"),
        F.sum(F.col("is_client_error").cast("int")).alias("nb_4xx"),
        # depassement recalcule depuis le contrat (sla_breach_calc), pas le flag fourni dans le log
        F.sum(F.coalesce(F.col("sla_breach_calc"), F.lit(False)).cast("int")).alias("nb_sla_breach"),
        F.avg(rt).alias("avg_rt"),
        # un seul percentile_approx pour les 3 valeurs : une seule passe sur les donnees
        F.percentile_approx(rt, [0.5, 0.95, 0.99]).alias("percentiles"),
        # une seule valeur par appli dans sla_contracts, max sert juste a la recuperer
        F.max("availability_target").alias("availability_target"),
        F.avg("retry_count").alias("avg_retry"),
        F.sum("total_bytes").alias("total_bytes"),
    )

    return (
        kpi.withColumn("nb_5xx", F.col("nb_5xx").cast("long"))
        .withColumn("nb_4xx", F.col("nb_4xx").cast("long"))
        .withColumn("nb_sla_breach", F.col("nb_sla_breach").cast("long"))
        .withColumn("error_rate", _taux("nb_5xx", "nb_events"))
        .withColumn("sla_breach_rate", _taux("nb_sla_breach", "nb_events"))
        .withColumn("p50_rt", F.col("percentiles")[0])
        .withColumn("p95_rt", F.col("percentiles")[1])
        .withColumn("p99_rt", F.col("percentiles")[2])
        # disponibilite vue par les appels : un 5xx = un appel en echec
        .withColumn("availability", 100 * (1 - F.col("error_rate")))
        .withColumn("availability_ok", F.col("availability") >= F.col("availability_target"))
        .select(
            "event_date", "app_id", "team_id",
            "nb_events", "nb_5xx", "nb_4xx", "nb_sla_breach",
            "error_rate", "sla_breach_rate",
            "avg_rt", "p50_rt", "p95_rt", "p99_rt",
            "availability", "availability_target", "availability_ok",
            "avg_retry", "total_bytes",
            "event_month",
        )
    )


def write_kpi(kpi, chemin):
    # quelques centaines de lignes par mois : coalesce(1) pour un seul fichier par dossier event_month
    # (sans ca, une centaine de fichiers de quelques Ko)
    # overwrite dynamique (session.py) : seuls les mois presents dans le run sont remplaces
    kpi.coalesce(1).write.mode("overwrite").partitionBy("event_month").parquet(chemin)
