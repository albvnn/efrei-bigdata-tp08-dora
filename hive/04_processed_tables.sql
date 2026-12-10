-- tables externes sur la zone processed (parquet ecrit par spark/dora_pipeline.py)
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" --hivevar ROOT=$ROOT -f hive/04_processed_tables.sql
--
-- noms et types repris du printSchema() de spark sur chaque dossier (schemas dans docs/schemas.md)
-- parquet : hive lit les colonnes par nom, pas par position
-- la colonne de partition n'est pas dans les fichiers, elle vient du nom du dossier (event_date=..., event_month=...)
-- les partitions sont declarees par 99_repair_partitions.sql (MSCK), a relancer apres chaque run spark
--
-- contrairement a logs_raw, plus besoin de filtrer l'en-tete ni de convertir event_ts : ce sont de vrais types

USE dora;

-- logs valides + referentiels + colonnes calculees, 900 000 lignes, 1 fichier par jour
-- partition par jour : un filtre sur event_date ne lit qu'un dossier sur 90
CREATE EXTERNAL TABLE IF NOT EXISTS dora.logs_enriched (
    event_id              STRING,
    event_ts              TIMESTAMP,
    event_hour            INT,
    app_id                STRING,
    team_id               STRING,
    service_name          STRING,
    environment           STRING,
    region                STRING,
    endpoint              STRING,
    event_type            STRING,
    severity              STRING,
    status_code           INT,
    response_time_ms      INT,
    bytes_in              BIGINT,
    bytes_out             BIGINT,
    request_id            STRING,
    trace_id              STRING,
    session_id            STRING,
    user_type             STRING,
    channel               STRING,
    dependency            STRING,
    deployment_id         STRING,
    build_version         STRING,
    host                  STRING,
    pod_name              STRING,
    retry_count           INT,
    error_code            STRING,
    is_sla_breach         BOOLEAN,
    message               STRING,
    -- referentiels
    app_name              STRING,
    criticality           STRING,
    tier                  STRING,
    runtime               STRING,
    team_name             STRING,
    domain                STRING,
    sla_ms                INT,
    availability_target   DOUBLE,
    rto_minutes           INT,
    audience              STRING,
    service_criticality   STRING,
    strategy              STRING,
    deployed_at           TIMESTAMP,
    -- colonnes calculees
    is_server_error       BOOLEAN,
    is_client_error       BOOLEAN,
    sla_breach_calc       BOOLEAN,
    sla_flag_mismatch     BOOLEAN,
    minutes_since_deploy  DOUBLE,
    total_bytes           BIGINT,
    event_month           STRING
)
COMMENT 'Logs valides enrichis avec les referentiels'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/processed/logs_enriched';

-- une ligne par jour et par application (1 080 lignes), 1 fichier par mois
CREATE EXTERNAL TABLE IF NOT EXISTS dora.kpi_app_daily (
    event_date           DATE,
    app_id               STRING,
    team_id              STRING,
    nb_events            BIGINT,
    nb_5xx               BIGINT,
    nb_4xx               BIGINT,
    nb_sla_breach        BIGINT,
    error_rate           DOUBLE COMMENT 'part de 5xx',
    sla_breach_rate      DOUBLE,
    avg_rt               DOUBLE,
    p50_rt               INT,
    p95_rt               INT,
    p99_rt               INT,
    availability         DOUBLE COMMENT '100 x (1 - error_rate)',
    availability_target  DOUBLE,
    availability_ok      BOOLEAN,
    avg_retry            DOUBLE,
    total_bytes          BIGINT
)
COMMENT 'KPIs journaliers par application'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/processed/kpi_app_daily';

-- une ligne par jour et par equipe (540 lignes), avec le budget de run
CREATE EXTERNAL TABLE IF NOT EXISTS dora.kpi_team_daily (
    event_date           DATE,
    team_id              STRING,
    team_name            STRING,
    nb_apps              BIGINT,
    nb_events            BIGINT,
    nb_5xx               BIGINT,
    nb_sla_breach        BIGINT,
    error_rate           DOUBLE,
    sla_breach_rate      DOUBLE,
    availability         DOUBLE,
    p95_rt               INT,
    run_budget           BIGINT,
    run_budget_daily     DOUBLE COMMENT 'run_budget / 365',
    cost_per_1k_events   DOUBLE,
    cost_per_sla_breach  DOUBLE,
    run_budget_ratio     DOUBLE
)
COMMENT 'KPIs journaliers par equipe avec budget'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/processed/kpi_team_daily';

-- une ligne par incident (149), detection par heure ou par jour (voir spark/dora/incidents.py)
CREATE EXTERNAL TABLE IF NOT EXISTS dora.incidents (
    incident_id     STRING COMMENT 'INC-<app_id>-<yyyyMMddHH>, cle de la table hbase dora:incidents',
    app_id          STRING,
    team_id         STRING,
    start_ts        TIMESTAMP,
    end_ts          TIMESTAMP COMMENT 'fin exclusive',
    duration_h      INT,
    detection       STRING COMMENT 'heure ou jour',
    nb_events       BIGINT,
    error_rate      DOUBLE,
    p95_rt          INT,
    nb_error_logs   BIGINT,
    sla_ms          INT,
    top_error_code  STRING,
    top_dependency  STRING,
    build_version   STRING,
    deployment_id   STRING,
    priority        STRING COMMENT 'P1 critical, P2 high, P3 sinon',
    hdfs_path       STRING COMMENT 'partition logs_enriched du debut de l incident'
)
COMMENT 'Incidents detectes par rapport a la baseline de chaque application'
PARTITIONED BY (event_month STRING)
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/processed/incidents';

-- metriques dora par application (12 lignes), non partitionne
CREATE EXTERNAL TABLE IF NOT EXISTS dora.dora_metrics (
    app_id                    STRING,
    team_id                   STRING,
    criticality               STRING,
    nb_deployments            BIGINT,
    nb_blue_green             BIGINT,
    nb_rolling                BIGINT,
    nb_canary                 BIGINT,
    deploy_freq_per_week      DOUBLE,
    nb_failed_deployments     BIGINT COMMENT 'incident dans les 24 h apres le deploiement',
    change_failure_rate       DOUBLE,
    nb_incidents              BIGINT,
    mttr_hours                DOUBLE,
    mttr_hours_hourly         DOUBLE COMMENT 'incidents horaires seulement',
    error_rate_before_deploy  DOUBLE,
    error_rate_after_deploy   DOUBLE
)
COMMENT 'Metriques DORA par application sur toute la periode'
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/processed/dora_metrics';

-- detail par deploiement (48 lignes), pour comparer les strategies
CREATE EXTERNAL TABLE IF NOT EXISTS dora.dora_deployments (
    deployment_id      STRING,
    app_id             STRING,
    build_version      STRING,
    deployed_at        TIMESTAMP,
    strategy           STRING,
    nb_events_before   BIGINT,
    nb_events_after    BIGINT,
    error_rate_before  DOUBLE COMMENT '24 h avant le deploiement',
    error_rate_after   DOUBLE COMMENT '24 h apres le deploiement',
    nb_incidents_24h   BIGINT,
    first_incident_id  STRING,
    is_failed          BOOLEAN,
    error_rate_delta   DOUBLE
)
COMMENT 'Impact de chaque deploiement'
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/processed/dora_deployments';
