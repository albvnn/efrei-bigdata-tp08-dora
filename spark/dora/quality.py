# regles de qualite sur les logs bruts (liste des regles dans docs/schemas.md)
#  - rejet : la ligne ne passe pas dans processed, elle part dans audit/rejects avec son motif
#  - alerte : la ligne est gardee, on compte juste les cas pour le resume d'execution

from pyspark.sql import Window
from pyspark.sql import functions as F

from dora.schemas import CORRUPT_COL, LOGS_REQUIRED

SEVERITES = ["INFO", "WARN", "ERROR"]

REJETS = [
    "CORRUPT_LINE",
    "MISSING_REQUIRED",
    "INVALID_STATUS",
    "NEGATIVE_VALUE",
    "INVALID_SEVERITY",
    "DATE_MISMATCH",
    "UNKNOWN_APP",
    "DUPLICATE_EVENT",
]

ALERTES = [
    "SLA_FLAG_MISMATCH",
    "ERROR_WITHOUT_CODE",
    "UNKNOWN_DEPLOYMENT",
    "TEAM_MISMATCH",
    # ~48 % des lignes du jeu fourni : en faire un rejet ferait perdre la moitie des donnees
    "EVENT_BEFORE_DEPLOY",
]


def _regles_rejet():
    c = F.col
    # le lecteur csv met deja les champs vides a null
    manquant = F.lit(False)
    for nom in LOGS_REQUIRED:
        manquant = manquant | c(nom).isNull()

    negatif = (c("response_time_ms") < 0) | (c("bytes_in") < 0) | (c("bytes_out") < 0) | (c("retry_count") < 0)

    # la date doit etre la meme partout : dans event_ts, dans event_date et dans le dossier year/month/day
    jour_dossier = F.concat_ws("-", "year", "month", "day")
    date_ko = (
        c("event_date").isNull()
        | (F.to_date("event_ts") != c("event_date"))
        | (F.date_format("event_date", "yyyy-MM-dd") != jour_dossier)
    )

    return {
        "CORRUPT_LINE": c(CORRUPT_COL).isNotNull(),
        "MISSING_REQUIRED": manquant,
        "INVALID_STATUS": ~c("status_code").between(100, 599),
        "NEGATIVE_VALUE": negatif,
        "INVALID_SEVERITY": c("severity").isNotNull() & ~c("severity").isin(SEVERITES),
        "DATE_MISMATCH": date_ko,
        "UNKNOWN_APP": c("app_id").isNotNull() & c("app_known").isNull(),
        "DUPLICATE_EVENT": c("event_id").isNotNull() & (c("rang") > 1),
    }


def _regles_alerte():
    c = F.col
    return {
        "SLA_FLAG_MISMATCH": c("is_sla_breach") != (c("response_time_ms") > c("sla_ms")),
        "ERROR_WITHOUT_CODE": c("status_code").between(500, 599)
        & (c("error_code").isNull() | (F.trim(c("error_code")) == "")),
        "UNKNOWN_DEPLOYMENT": c("deployment_id").isNotNull() & c("deployed_at").isNull(),
        "TEAM_MISMATCH": c("team_id") != c("app_team_id"),
        "EVENT_BEFORE_DEPLOY": c("event_ts") < c("deployed_at"),
    }


def apply_quality(logs, refs, run_id):
    """renvoie (lignes valides, lignes rejetees avec reject_reason, dict alerte -> nb de lignes)"""
    colonnes = [c for c in logs.columns if c != "source"]

    apps = refs["applications"].select(
        "app_id", F.lit(True).alias("app_known"), F.col("team_id").alias("app_team_id")
    )

    # doublons : on garde la premiere occurrence, et le jeu fourni avant le jeu de test
    w = Window.partitionBy("event_id").orderBy(F.col("event_ts").asc_nulls_last(), "source")

    checked = logs.join(F.broadcast(apps), "app_id", "left").withColumn("rang", F.row_number().over(w))

    # une colonne par regle (le code ou null), array_compact enleve les null : il reste la liste des motifs
    motifs = [F.when(cond, F.lit(code)) for code, cond in _regles_rejet().items()]
    checked = checked.withColumn("motifs", F.array_compact(F.array(*motifs))).cache()

    valid = checked.filter(F.size("motifs") == 0)
    rejects = (
        checked.filter(F.size("motifs") > 0)
        .withColumn("reject_reason", F.concat_ws("|", "motifs"))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("rejected_at", F.current_timestamp())
        .select(*colonnes, "source", "reject_reason", "run_id", "rejected_at")
    )

    alerts = compter_alertes(valid, refs)
    valid = valid.select(*colonnes)
    return valid, rejects, alerts


def compter_alertes(valid, refs):
    sla = refs["sla_contracts"].select("app_id", "sla_ms")
    deps = refs["deployments"].select("deployment_id", "deployed_at")
    df = valid.join(F.broadcast(sla), "app_id", "left").join(F.broadcast(deps), "deployment_id", "left")

    # un seul passage sur les donnees pour toutes les alertes
    # coalesce : une comparaison avec null (ex sla_ms absent) ne compte pas comme alerte
    sommes = [
        F.sum(F.coalesce(cond, F.lit(False)).cast("int")).alias(code) for code, cond in _regles_alerte().items()
    ]
    ligne = df.agg(*sommes).first()
    return {code: (ligne[code] or 0) for code in ALERTES}


def write_rejects(rejects, paths, run_id):
    # un dossier par run : audit/rejects/run_id=<id>, on garde l'historique de tous les runs
    # run_id est deja dans le nom du dossier, spark et hive le retrouvent comme colonne de partition
    # peu de lignes (0 sur le jeu fourni) : coalesce(1) pour un seul fichier
    rejects.drop("run_id").coalesce(1).write.mode("overwrite").parquet(paths.rejects(run_id))


def compter_motifs(rejects):
    # une ligne peut avoir plusieurs motifs ("INVALID_STATUS|NEGATIVE_VALUE"), on les compte chacun
    lignes = (
        rejects.select(F.explode(F.split("reject_reason", r"\|")).alias("motif"))
        .groupBy("motif")
        .count()
        .collect()
    )
    nb = {code: 0 for code in REJETS}
    for r in lignes:
        nb[r.motif] = r["count"]
    return nb
