# Schémas des données

Ce document fixe les colonnes, les types et les champs obligatoires de chaque jeu de données.
Il sert de référence pour `spark/dora/schemas.py` (lecture Spark) et pour les tables Hive.

On type tout explicitement à la lecture : pas d'`inferSchema`, qui relit les fichiers une fois de plus
et peut se tromper (par exemple `event_hour` = `05` lu comme une chaîne, ou un budget lu en int puis en double selon le fichier).

Colonne « Obligatoire » : si la valeur est absente, la ligne est rejetée (code `MISSING_REQUIRED`).
Les autres contrôles sont détaillés dans `docs/qualite_audit.md`.

## 1. Logs applicatifs (`raw/application_logs`)

CSV avec en-tête, séparateur `,`, un fichier par jour dans `year=YYYY/month=MM/day=DD/`.
30 colonnes, environ 10 000 lignes par jour sur le jeu Docker.

| Colonne | Type Spark | Type Hive (raw) | Obligatoire | Règle / remarque |
|---|---|---|---|---|
| `event_id` | StringType | STRING | oui | UUID, unique sur tout le jeu (`DUPLICATE_EVENT` sinon) |
| `event_ts` | TimestampType | STRING | oui | format `yyyy-MM-dd'T'HH:mm:ss`. En STRING côté Hive car le `T` n'est pas lu comme TIMESTAMP |
| `event_date` | DateType | DATE | non | doit valoir `to_date(event_ts)` et correspondre à la partition `year/month/day` (`DATE_MISMATCH`) |
| `event_hour` | IntegerType | INT | non | 0 à 23, écrit sur 2 chiffres dans le CSV (`05`) |
| `app_id` | StringType | STRING | oui | doit exister dans `applications` (`UNKNOWN_APP`) |
| `team_id` | StringType | STRING | non | doit être l'équipe de l'appli (alerte `TEAM_MISMATCH`) |
| `service_name` | StringType | STRING | non | avec `app_id` et `endpoint`, clé vers `services` |
| `environment` | StringType | STRING | non | `prod` ou `preprod` |
| `region` | StringType | STRING | non | `eu-west-1`, `eu-west-3`, `eu-central-1` |
| `endpoint` | StringType | STRING | non | ex. `/checkout` |
| `event_type` | StringType | STRING | non | `http_request`, `dependency_call`, `business_event`, `job_step` |
| `severity` | StringType | STRING | non | `INFO`, `WARN` ou `ERROR`, sinon rejet `INVALID_SEVERITY` |
| `status_code` | IntegerType | INT | oui | entre 100 et 599 (`INVALID_STATUS`). Dans le jeu : 2xx, 4xx et 5xx |
| `response_time_ms` | IntegerType | INT | oui | >= 0 (`NEGATIVE_VALUE`) |
| `bytes_in` | LongType | BIGINT | non | >= 0 |
| `bytes_out` | LongType | BIGINT | non | >= 0 |
| `request_id` | StringType | STRING | non | `req-YYYYMMDD-nnnnnnnn`, sert de RowKey HBase |
| `trace_id` | StringType | STRING | non | |
| `session_id` | StringType | STRING | non | |
| `user_type` | StringType | STRING | non | `customer`, `employee`, `anonymous`, `service_account` |
| `channel` | StringType | STRING | non | `web`, `mobile`, `api`, `batch` |
| `dependency` | StringType | STRING | non | `redis`, `kafka`, `postgres`, `partner_api`, `hdfs`, `none` |
| `deployment_id` | StringType | STRING | non | clé vers `deployments` (alerte `UNKNOWN_DEPLOYMENT` si absent du référentiel) |
| `build_version` | StringType | STRING | non | ex. `v3.3.3` |
| `host` | StringType | STRING | non | |
| `pod_name` | StringType | STRING | non | |
| `retry_count` | IntegerType | INT | non | >= 0, entre 0 et 3 dans le jeu |
| `error_code` | StringType | STRING | non | vide dans ~90 % des lignes, c'est normal (pas d'erreur). Valeurs : `TIMEOUT`, `HTTP_500`, `VALIDATION_ERROR`, `DEPENDENCY_DOWN` |
| `is_sla_breach` | BooleanType | BOOLEAN | non | `true` / `false`. On vérifie qu'il vaut `response_time_ms > sla_ms` (alerte `SLA_FLAG_MISMATCH`) |
| `message` | StringType | STRING | non | texte libre, pas de virgule dans le jeu fourni |

Colonnes ajoutées par Spark à la lecture :

- `_corrupt_record` (StringType) : la ligne brute quand Spark n'arrive pas à la parser (mode `PERMISSIVE`), rejet `CORRUPT_LINE` ;
- `year`, `month`, `day` (STRING) : colonnes de partition déduites des dossiers. On désactive l'inférence de type des partitions pour garder `month = "01"` et pas `1`.

Dans Hive, la table `dora.logs_raw` reprend les 30 colonnes ci-dessus et a `year`, `month`, `day` en `PARTITIONED BY`.

## 2. Référentiels (`reference/<nom>`)

Un CSV avec en-tête par dossier. Petits volumes, donc toujours joints en broadcast côté Spark.

### applications (12 lignes)

| Colonne | Type Spark | Type Hive | Obligatoire | Remarque |
|---|---|---|---|---|
| `app_id` | StringType | STRING | oui | clé, unique |
| `app_name` | StringType | STRING | non | |
| `team_id` | StringType | STRING | oui | équipe responsable, clé vers `teams` |
| `criticality` | StringType | STRING | non | `critical`, `high`, `medium`, `low` (sert pour la priorité des incidents) |
| `runtime` | StringType | STRING | non | `java`, `python`, `go`, `nodejs`, `scala` |
| `tier` | StringType | STRING | non | `tier_1` à `tier_3` |
| `primary_region` | StringType | STRING | non | |

### teams (6 lignes)

| Colonne | Type Spark | Type Hive | Obligatoire | Remarque |
|---|---|---|---|---|
| `team_id` | StringType | STRING | oui | clé, unique |
| `team_name` | StringType | STRING | non | |
| `domain` | StringType | STRING | non | `finance`, `security`, `risk`... |
| `location` | StringType | STRING | non | ville |

### team_budgets (6 lignes)

| Colonne | Type Spark | Type Hive | Obligatoire | Remarque |
|---|---|---|---|---|
| `team_id` | StringType | STRING | oui | clé (un budget par équipe pour 2026) |
| `budget_year` | IntegerType | INT | oui | 2026 partout |
| `currency` | StringType | STRING | non | EUR |
| `annual_budget` | LongType | BIGINT | non | montants entiers en euros |
| `cloud_budget` | LongType | BIGINT | non | |
| `run_budget` | LongType | BIGINT | non | utilisé pour le coût par événement / par dépassement SLA |
| `compliance_budget` | LongType | BIGINT | non | |
| `run_budget_ratio` | DoubleType | DOUBLE | non | `run_budget / annual_budget` |
| `budget_domain` | StringType | STRING | non | |

### services (12 lignes)

| Colonne | Type Spark | Type Hive | Obligatoire | Remarque |
|---|---|---|---|---|
| `service_name` | StringType | STRING | oui | |
| `app_id` | StringType | STRING | oui | |
| `endpoint` | StringType | STRING | oui | |
| `audience` | StringType | STRING | non | `customer`, `backoffice`, `system` |
| `criticality` | StringType | STRING | non | renommée `service_criticality` après jointure (même nom que dans `applications`) |

### sla_contracts (12 lignes)

| Colonne | Type Spark | Type Hive | Obligatoire | Remarque |
|---|---|---|---|---|
| `app_id` | StringType | STRING | oui | clé, une ligne par appli |
| `sla_ms` | IntegerType | INT | oui | 250, 500, 900 ou 1500 ms |
| `availability_target` | DoubleType | DOUBLE | non | 99.0 ou 99.5 (en %) |
| `rto_minutes` | IntegerType | INT | non | |
| `rpo_minutes` | IntegerType | INT | non | |

### deployments (48 lignes, 4 par appli)

| Colonne | Type Spark | Type Hive | Obligatoire | Remarque |
|---|---|---|---|---|
| `deployment_id` | StringType | STRING | oui | clé, unique |
| `app_id` | StringType | STRING | oui | |
| `build_version` | StringType | STRING | non | |
| `deployed_at` | TimestampType | STRING | non | même format que `event_ts`. Tous les déploiements sont entre le 05/01 et le 20/01/2026 |
| `strategy` | StringType | STRING | non | `blue_green`, `rolling`, `canary` |

## 3. Clés de jointure

| Jointure | Clé | Type | Remarque |
|---|---|---|---|
| logs → applications | `app_id` | left | sert aussi au contrôle `UNKNOWN_APP` |
| logs → sla_contracts | `app_id` | left | apporte `sla_ms` |
| logs → teams | `team_id` | left | |
| teams → team_budgets | `team_id` | left | utilisé pour les KPIs par équipe |
| logs → services | `(app_id, service_name, endpoint)` | left | clé composée, 100 % de correspondance sur le jeu fourni |
| logs → deployments | `deployment_id` | left | apporte `deployed_at` et `strategy` |

Toutes les jointures sont en left pour ne perdre aucune ligne de log. Les clés côté référentiel sont uniques,
donc le nombre de lignes doit être le même avant et après l'enrichissement (vérifié dans le pipeline).

## 4. Schémas de sortie (zone `processed`)

Colonnes prévues, elles peuvent encore bouger un peu pendant l'implémentation.
Les tables Hive de `hive/04_processed_tables.sql` doivent reprendre exactement les noms et types écrits par Spark.

### logs_enriched (Parquet, partition `event_date`)

Toutes les colonnes des logs (sauf `_corrupt_record`, `year`, `month`, `day`), plus :

| Colonne | Type | Origine |
|---|---|---|
| `app_name`, `criticality`, `tier`, `runtime` | STRING | applications |
| `team_name`, `domain` | STRING | teams |
| `sla_ms` | INT | sla_contracts |
| `availability_target` | DOUBLE | sla_contracts |
| `rto_minutes` | INT | sla_contracts |
| `audience`, `service_criticality` | STRING | services |
| `strategy` | STRING | deployments |
| `deployed_at` | TIMESTAMP | deployments |
| `is_server_error` | BOOLEAN | `status_code` entre 500 et 599 |
| `is_client_error` | BOOLEAN | `status_code` entre 400 et 499 |
| `sla_breach_calc` | BOOLEAN | `response_time_ms > sla_ms` |
| `sla_flag_mismatch` | BOOLEAN | `is_sla_breach != sla_breach_calc` |
| `minutes_since_deploy` | DOUBLE | `(event_ts - deployed_at) / 60`, négatif si l'événement est avant le déploiement |
| `total_bytes` | BIGINT | `bytes_in + bytes_out` |
| `event_month` | STRING | `yyyy-MM` |

`event_ts` passe en vrai TIMESTAMP ici (contrairement à la table raw).

### kpi_app_daily (Parquet, partition `event_month`)

Une ligne par jour et par application.

| Colonne | Type |
|---|---|
| `event_date` | DATE |
| `app_id`, `team_id` | STRING |
| `nb_events`, `nb_5xx`, `nb_4xx`, `nb_sla_breach` | BIGINT |
| `error_rate` | DOUBLE (part de 5xx) |
| `sla_breach_rate` | DOUBLE |
| `avg_rt` | DOUBLE |
| `p50_rt`, `p95_rt`, `p99_rt` | INT (`percentile_approx`) |
| `availability` | DOUBLE (`100 × (1 − nb_5xx / nb_events)`) |
| `availability_target` | DOUBLE |
| `availability_ok` | BOOLEAN |
| `avg_retry` | DOUBLE |
| `total_bytes` | BIGINT |

### kpi_team_daily (Parquet, partition `event_month`)

Une ligne par jour et par équipe.

| Colonne | Type |
|---|---|
| `event_date` | DATE |
| `team_id`, `team_name` | STRING |
| `nb_apps` | BIGINT |
| `nb_events`, `nb_5xx`, `nb_sla_breach` | BIGINT |
| `error_rate`, `sla_breach_rate`, `availability` | DOUBLE |
| `p95_rt` | INT |
| `run_budget` | BIGINT |
| `run_budget_daily` | DOUBLE (`run_budget / 365`) |
| `cost_per_1k_events` | DOUBLE |
| `cost_per_sla_breach` | DOUBLE |
| `run_budget_ratio` | DOUBLE |

### incidents (Parquet, partition `event_month`)

Une ligne par incident : heures anormales consécutives regroupées, ou journée anormale entière
(règles de détection en tête de `spark/dora/incidents.py`).

| Colonne | Type |
|---|---|
| `incident_id` | STRING (`INC-<app_id>-<yyyyMMddHH>`) |
| `app_id`, `team_id` | STRING |
| `start_ts`, `end_ts` | TIMESTAMP |
| `duration_h` | INT |
| `detection` | STRING (`heure` ou `jour`) |
| `nb_events` | BIGINT |
| `error_rate` | DOUBLE |
| `p95_rt`, `sla_ms` | INT |
| `nb_error_logs` | BIGINT (logs de sévérité `ERROR`) |
| `top_error_code`, `top_dependency` | STRING |
| `build_version`, `deployment_id` | STRING |
| `priority` | STRING (`P1` appli critical, `P2` high, `P3` sinon) |
| `hdfs_path` | STRING (partition `logs_enriched` correspondante) |

### dora_metrics (Parquet, non partitionné)

Une ligne par application, calculée sur toute la période (les déploiements sont tous entre le 05/01 et le 20/01).
Une appli utilise plusieurs stratégies selon les déploiements : on compte chacune au lieu d'en garder une seule.

| Colonne | Type |
|---|---|
| `app_id`, `team_id`, `criticality` | STRING |
| `nb_deployments` | BIGINT |
| `nb_blue_green`, `nb_rolling`, `nb_canary` | BIGINT |
| `deploy_freq_per_week` | DOUBLE (sur la fenêtre de déploiement, 15 jours) |
| `nb_failed_deployments` | BIGINT (un incident commence dans les 24 h après le déploiement) |
| `change_failure_rate` | DOUBLE |
| `nb_incidents` | BIGINT |
| `mttr_hours` | DOUBLE (tous les incidents, ceux de type `jour` comptent 24 h) |
| `mttr_hours_hourly` | DOUBLE (incidents de type `heure` seulement) |
| `error_rate_before_deploy`, `error_rate_after_deploy` | DOUBLE (moyenne sur les déploiements, 24 h avant / après) |

Le lead time for changes n'est pas calculable : il n'y a pas de date de commit dans les données.

### dora_deployments (Parquet, non partitionné)

Une ligne par déploiement (48), pour comparer les stratégies.

| Colonne | Type |
|---|---|
| `deployment_id`, `app_id`, `build_version`, `strategy` | STRING |
| `deployed_at` | TIMESTAMP |
| `nb_events_before`, `nb_events_after` | BIGINT (24 h avant / après) |
| `error_rate_before`, `error_rate_after`, `error_rate_delta` | DOUBLE |
| `nb_incidents_24h` | BIGINT |
| `first_incident_id` | STRING |
| `is_failed` | BOOLEAN |
