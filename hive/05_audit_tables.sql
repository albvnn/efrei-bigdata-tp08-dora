-- tables externes sur la zone audit (ecrite par le pipeline spark)
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" --hivevar ROOT=$ROOT -f hive/05_audit_tables.sql
--
-- partition run_id : chaque run ecrit son propre dossier, on garde l'historique de toutes les executions
-- les partitions sont declarees par 99_repair_partitions.sql (MSCK), a relancer apres chaque run
-- parquet : hive lit les colonnes par nom, l'ordre n'a pas besoin de suivre celui de spark

USE dora;

-- lignes rejetees par les regles de qualite : colonnes du log brut + motif(s)
-- 0 ligne sur le jeu fourni, ~18 avec --with-quality-samples
-- reject_reason peut contenir plusieurs motifs separes par | (ex INVALID_STATUS|NEGATIVE_VALUE)
CREATE EXTERNAL TABLE IF NOT EXISTS dora.audit_rejects (
    event_id          STRING,
    event_ts          TIMESTAMP,
    event_date        DATE,
    event_hour        INT,
    app_id            STRING,
    team_id           STRING,
    service_name      STRING,
    environment       STRING,
    region            STRING,
    endpoint          STRING,
    event_type        STRING,
    severity          STRING,
    status_code       INT,
    response_time_ms  INT,
    bytes_in          BIGINT,
    bytes_out         BIGINT,
    request_id        STRING,
    trace_id          STRING,
    session_id        STRING,
    user_type         STRING,
    channel           STRING,
    dependency        STRING,
    deployment_id     STRING,
    build_version     STRING,
    host              STRING,
    pod_name          STRING,
    retry_count       INT,
    error_code        STRING,
    is_sla_breach     BOOLEAN,
    message           STRING,
    -- ligne brute quand le csv n'a pas pu etre lu (CORRUPT_LINE), backquotes a cause du _
    `_corrupt_record` STRING,
    year              STRING,
    month             STRING,
    day               STRING,
    source            STRING COMMENT 'application_logs ou quality_samples',
    reject_reason     STRING,
    rejected_at       TIMESTAMP
)
COMMENT 'Lignes rejetees par la qualite, un dossier par run'
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/audit/rejects';

-- resume d'execution : une ligne par run, a plat (pas de map ni struct, mal relus entre spark et hive)
-- les details par motif, par alerte et par sortie sont des chaines json : get_json_object pour les lire
CREATE EXTERNAL TABLE IF NOT EXISTS dora.audit_runs (
    status                STRING COMMENT 'SUCCESS ou FAILED',
    error                 STRING,
    started_at            TIMESTAMP,
    ended_at              TIMESTAMP,
    duration_s            DOUBLE,
    start_date            STRING,
    end_date              STRING,
    with_quality_samples  BOOLEAN,
    spark_app_id          STRING,
    master                STRING,
    rows_read             BIGINT,
    rows_valid            BIGINT,
    rows_rejected         BIGINT,
    rows_enriched         BIGINT,
    rejects_by_reason     STRING COMMENT 'json motif -> nb de lignes',
    alerts_by_type        STRING COMMENT 'json alerte -> nb de lignes',
    outputs               STRING COMMENT 'json : lignes, fichiers et taille de chaque sortie',
    args                  STRING COMMENT 'json : arguments du run'
)
COMMENT 'Resume de chaque execution du pipeline'
PARTITIONED BY (run_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:ROOT}/audit/runs';

-- exemples (apres 99_repair_partitions.sql) :
--
-- rejets par motif pour le dernier run (une ligne peut compter pour plusieurs motifs)
-- hive refuse une sous-requete dans le WHERE avec un LATERAL VIEW : on passe par une jointure dans un WITH
-- et hive.auto.convert.join=false, le map join plante dans le conteneur (voir hive/queries/q02)
--   SET hive.auto.convert.join=false;
--   WITH dernier_run AS (
--       SELECT r.reject_reason
--       FROM dora.audit_rejects r
--       JOIN (SELECT run_id FROM dora.audit_runs ORDER BY started_at DESC LIMIT 1) d ON r.run_id = d.run_id
--   )
--   SELECT motif, count(*) AS nb_lignes
--   FROM dernier_run
--   LATERAL VIEW explode(split(reject_reason, '\\|')) m AS motif
--   GROUP BY motif
--   ORDER BY nb_lignes DESC;
--   resultat avec --with-quality-samples : MISSING_REQUIRED 5, NEGATIVE_VALUE 4, INVALID_STATUS 3,
--   CORRUPT_LINE 3, INVALID_SEVERITY 2, DUPLICATE_EVENT 2, DATE_MISMATCH 2, UNKNOWN_APP 1 (18 lignes)
--
-- historique des runs : duree, volumes et statut
--   SELECT run_id, status, started_at, duration_s, rows_read, rows_rejected, with_quality_samples
--   FROM dora.audit_runs
--   ORDER BY started_at;
--
-- une valeur dans le json : nombre de lignes sans code d'erreur sur des 5xx, par run
--   SELECT run_id, get_json_object(alerts_by_type, '$.ERROR_WITHOUT_CODE') AS error_without_code
--   FROM dora.audit_runs
--   ORDER BY run_id;
