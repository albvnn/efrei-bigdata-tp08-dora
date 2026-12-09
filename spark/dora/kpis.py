# kpis journaliers calcules sur les logs enrichis (schemas de sortie dans docs/schemas.md)
#  - kpi_app_daily : une ligne par jour et par application
#  - kpi_team_daily : une ligne par jour et par equipe, avec le budget de run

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


def kpi_team_daily(enriched, refs):
    # repart des logs et pas de kpi_app_daily : un p95 ne se moyenne pas, il faut toutes les lignes de l'equipe
    kpi = enriched.groupBy("event_date", "event_month", "team_id").agg(
        F.max("team_name").alias("team_name"),
        F.countDistinct("app_id").alias("nb_apps"),
        F.count("*").alias("nb_events"),
        F.sum(F.col("is_server_error").cast("int")).cast("long").alias("nb_5xx"),
        F.sum(F.coalesce(F.col("sla_breach_calc"), F.lit(False)).cast("int")).cast("long").alias("nb_sla_breach"),
        F.percentile_approx("response_time_ms", 0.95).alias("p95_rt"),
    )

    # un seul budget par equipe (2026) : applique aussi aux jours de decembre 2025 du jeu, faute d'autre annee
    budgets = refs["team_budgets"].select("team_id", "run_budget", "run_budget_ratio")
    kpi = kpi.join(F.broadcast(budgets), "team_id", "left")

    return (
        kpi.withColumn("error_rate", _taux("nb_5xx", "nb_events"))
        .withColumn("sla_breach_rate", _taux("nb_sla_breach", "nb_events"))
        .withColumn("availability", 100 * (1 - F.col("error_rate")))
        # budget annuel ramene a la journee pour le comparer a l'activite du jour
        .withColumn("run_budget_daily", F.col("run_budget") / 365.0)
        # cout de run pour 1000 appels, et par appel hors SLA : relie la fiabilite au budget
        .withColumn("cost_per_1k_events", 1000 * F.col("run_budget_daily") / F.col("nb_events"))
        .withColumn(
            "cost_per_sla_breach",
            F.when(F.col("nb_sla_breach") > 0, F.col("run_budget_daily") / F.col("nb_sla_breach")),
        )
        .select(
            "event_date", "team_id", "team_name", "nb_apps",
            "nb_events", "nb_5xx", "nb_sla_breach",
            "error_rate", "sla_breach_rate", "availability", "p95_rt",
            "run_budget", "run_budget_daily", "cost_per_1k_events", "cost_per_sla_breach", "run_budget_ratio",
            "event_month",
        )
    )


def write_kpi(kpi, chemin):
    # quelques centaines de lignes par mois : coalesce(1) pour un seul fichier par dossier event_month
    # (sans ca, une centaine de fichiers de quelques Ko)
    # overwrite dynamique (session.py) : seuls les mois presents dans le run sont remplaces
    kpi.coalesce(1).write.mode("overwrite").partitionBy("event_month").parquet(chemin)
