# schemas explicites des donnees du datalake (detail des colonnes dans docs/schemas.md)
# pas d'inferSchema : ca relit les fichiers une fois de plus et les types ne sont pas fiables

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"
DATE_FORMAT = "yyyy-MM-dd"
# attention : il faut spark.sql.legacy.timeParserPolicy=CORRECTED dans la session,
# sinon une date invalide (ex 2026-13-45) fait planter tout le job au lieu de finir en _corrupt_record

# colonne remplie par spark avec la ligne brute quand elle n'est pas lisible (mode PERMISSIVE)
CORRUPT_COL = "_corrupt_record"


def _schema(colonnes):
    return StructType([StructField(nom, type_(), True) for nom, type_ in colonnes])


# logs : l'ordre doit etre exactement celui de l'en-tete du csv
LOGS_COLUMNS = [
    ("event_id", StringType),
    ("event_ts", TimestampType),
    ("event_date", DateType),
    ("event_hour", IntegerType),
    ("app_id", StringType),
    ("team_id", StringType),
    ("service_name", StringType),
    ("environment", StringType),
    ("region", StringType),
    ("endpoint", StringType),
    ("event_type", StringType),
    ("severity", StringType),
    ("status_code", IntegerType),
    ("response_time_ms", IntegerType),
    ("bytes_in", LongType),
    ("bytes_out", LongType),
    ("request_id", StringType),
    ("trace_id", StringType),
    ("session_id", StringType),
    ("user_type", StringType),
    ("channel", StringType),
    ("dependency", StringType),
    ("deployment_id", StringType),
    ("build_version", StringType),
    ("host", StringType),
    ("pod_name", StringType),
    ("retry_count", IntegerType),
    ("error_code", StringType),
    ("is_sla_breach", BooleanType),
    ("message", StringType),
]

LOGS_SCHEMA = _schema(LOGS_COLUMNS + [(CORRUPT_COL, StringType)])

# si une de ces colonnes est vide la ligne est rejetee (MISSING_REQUIRED)
LOGS_REQUIRED = ["event_id", "event_ts", "app_id", "status_code", "response_time_ms"]


REF_COLUMNS = {
    "applications": [
        ("app_id", StringType),
        ("app_name", StringType),
        ("team_id", StringType),
        ("criticality", StringType),
        ("runtime", StringType),
        ("tier", StringType),
        ("primary_region", StringType),
    ],
    "teams": [
        ("team_id", StringType),
        ("team_name", StringType),
        ("domain", StringType),
        ("location", StringType),
    ],
    "team_budgets": [
        ("team_id", StringType),
        ("budget_year", IntegerType),
        ("currency", StringType),
        ("annual_budget", LongType),
        ("cloud_budget", LongType),
        ("run_budget", LongType),
        ("compliance_budget", LongType),
        ("run_budget_ratio", DoubleType),
        ("budget_domain", StringType),
    ],
    "services": [
        ("service_name", StringType),
        ("app_id", StringType),
        ("endpoint", StringType),
        ("audience", StringType),
        ("criticality", StringType),
    ],
    "sla_contracts": [
        ("app_id", StringType),
        ("sla_ms", IntegerType),
        ("availability_target", DoubleType),
        ("rto_minutes", IntegerType),
        ("rpo_minutes", IntegerType),
    ],
    "deployments": [
        ("deployment_id", StringType),
        ("app_id", StringType),
        ("build_version", StringType),
        ("deployed_at", TimestampType),
        ("strategy", StringType),
    ],
}

REF_SCHEMAS = {nom: _schema(colonnes) for nom, colonnes in REF_COLUMNS.items()}

# cles des referentiels, elles doivent etre uniques (sinon les jointures dupliquent des logs)
REF_KEYS = {
    "applications": ["app_id"],
    "teams": ["team_id"],
    "team_budgets": ["team_id"],
    "services": ["app_id", "service_name", "endpoint"],
    "sla_contracts": ["app_id"],
    "deployments": ["deployment_id"],
}
