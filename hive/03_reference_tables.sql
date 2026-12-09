-- tables externes sur les referentiels (un csv avec en-tete par dossier reference/<nom>)
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" --hivevar ROOT=$ROOT -f hive/03_reference_tables.sql
--
-- petites tables non partitionnees, l'ordre des colonnes suit l'en-tete de chaque csv
-- deployed_at reste en STRING comme event_ts (format avec T) :
--   CAST(regexp_replace(deployed_at, 'T', ' ') AS TIMESTAMP) pour le convertir

USE dora;

-- 12 lignes attendues
CREATE EXTERNAL TABLE IF NOT EXISTS dora.ref_applications (
    app_id          STRING,
    app_name        STRING,
    team_id         STRING,
    criticality     STRING,
    runtime         STRING,
    tier            STRING,
    primary_region  STRING
)
COMMENT 'Referentiel des applications'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:ROOT}/reference/applications'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 6 lignes attendues
CREATE EXTERNAL TABLE IF NOT EXISTS dora.ref_teams (
    team_id    STRING,
    team_name  STRING,
    domain     STRING,
    location   STRING
)
COMMENT 'Referentiel des equipes'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:ROOT}/reference/teams'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 6 lignes attendues (un budget 2026 par equipe)
CREATE EXTERNAL TABLE IF NOT EXISTS dora.ref_team_budgets (
    team_id            STRING,
    budget_year        INT,
    currency           STRING,
    annual_budget      BIGINT,
    cloud_budget       BIGINT,
    run_budget         BIGINT,
    compliance_budget  BIGINT,
    run_budget_ratio   DOUBLE,
    budget_domain      STRING
)
COMMENT 'Budgets annuels par equipe'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:ROOT}/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 12 lignes attendues (un service par application)
CREATE EXTERNAL TABLE IF NOT EXISTS dora.ref_services (
    service_name  STRING,
    app_id        STRING,
    endpoint      STRING,
    audience      STRING,
    criticality   STRING
)
COMMENT 'Referentiel des services (cle app_id, service_name, endpoint)'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:ROOT}/reference/services'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 12 lignes attendues
CREATE EXTERNAL TABLE IF NOT EXISTS dora.ref_sla_contracts (
    app_id               STRING,
    sla_ms               INT,
    availability_target  DOUBLE,
    rto_minutes          INT,
    rpo_minutes          INT
)
COMMENT 'Contrats SLA par application'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:ROOT}/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count'='1');

-- 48 lignes attendues (4 par application, toutes entre le 05/01 et le 20/01/2026)
CREATE EXTERNAL TABLE IF NOT EXISTS dora.ref_deployments (
    deployment_id  STRING,
    app_id         STRING,
    build_version  STRING,
    deployed_at    STRING,
    strategy       STRING
)
COMMENT 'Deploiements par application'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:ROOT}/reference/deployments'
TBLPROPERTIES ('skip.header.line.count'='1');

-- verification : 12, 6, 6, 12, 12, 48
-- meme piege que logs_raw (voir 02_raw_tables.sql) : un count(*) lance un job et compte l'en-tete du csv,
-- on obtient 13, 7, 7, 13, 13, 49 sans le filtre sur la premiere colonne
--   SELECT 'applications', count(*) FROM dora.ref_applications WHERE app_id <> 'app_id'
--   UNION ALL SELECT 'teams', count(*) FROM dora.ref_teams WHERE team_id <> 'team_id'
--   UNION ALL SELECT 'team_budgets', count(*) FROM dora.ref_team_budgets WHERE team_id <> 'team_id'
--   UNION ALL SELECT 'services', count(*) FROM dora.ref_services WHERE service_name <> 'service_name'
--   UNION ALL SELECT 'sla_contracts', count(*) FROM dora.ref_sla_contracts WHERE app_id <> 'app_id'
--   UNION ALL SELECT 'deployments', count(*) FROM dora.ref_deployments WHERE deployment_id <> 'deployment_id';
-- dans une jointure avec les logs, la ligne d'en-tete d'un referentiel ne matche aucun log, pas besoin de filtre
