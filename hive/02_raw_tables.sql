-- table externe sur les logs bruts, directement sur les csv fournis (zone raw jamais reecrite)
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" --hivevar ROOT=$ROOT -f hive/02_raw_tables.sql
--
-- EXTERNAL : un DROP TABLE supprime seulement la definition dans le metastore, pas les fichiers HDFS
-- PARTITIONED BY year/month/day : reprend l'arborescence fournie, un filtre sur ces colonnes ne lit qu'un dossier
-- les partitions ne sont pas vues tant qu'on n'a pas fait MSCK REPAIR TABLE (hive/99_repair_partitions.sql)
--
-- event_ts reste en STRING : le format 2026-01-15T23:07:09 (avec le T) n'est pas lu comme TIMESTAMP par Hive,
-- on obtiendrait NULL. Pour le convertir : CAST(regexp_replace(event_ts, 'T', ' ') AS TIMESTAMP)
-- l'ordre des colonnes doit etre exactement celui de l'en-tete du csv (30 colonnes)

USE dora;

CREATE EXTERNAL TABLE IF NOT EXISTS dora.logs_raw (
    event_id          STRING,
    event_ts          STRING,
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
    message           STRING
)
COMMENT 'Logs applicatifs bruts (csv fournis, un fichier par jour)'
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT DELIMITED
    FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:ROOT}/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count'='1');

-- attention a skip.header.line.count : il n'est respecte que si Hive lit les fichiers sans lancer de job
-- (SELECT * ... LIMIT). Des qu'il y a un job (count, group by, join), le moteur mr du conteneur passe par
-- CombineHiveInputFormat qui ignore cette propriete : l'en-tete de chaque csv est lu comme une ligne de donnees
-- (900 090 lignes au lieu de 900 000, 10 001 par jour). Dans les requetes on filtre donc l'en-tete :
--   WHERE event_id <> 'event_id'
-- (SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat corrige aussi, mais 5 fois plus lent)

-- verification apres MSCK REPAIR TABLE :
--   SHOW PARTITIONS dora.logs_raw;                                           -- 90 partitions attendues
--   SELECT count(*) FROM dora.logs_raw WHERE event_id <> 'event_id';         -- 900 000 lignes sur le jeu Docker
--   SELECT * FROM dora.logs_raw WHERE year='2026' AND month='01' AND day='15' LIMIT 5;
