# Modèle HBase

Premier jet du modèle : cas d'accès, tables, RowKey et familles.
La doc sera complétée (justifications détaillées, volumes réels, limites) une fois l'export Spark et l'import en place.

HBase sert uniquement aux **accès rapides et ciblés** (lecture par clé ou petit scan).
Les analyses (agrégats, filtres sur une période, jointures) restent dans Hive sur la zone `processed`.
HBase ne contient donc **pas** une copie des 900 000 logs : seulement ce qui répond à un cas d'accès précis.

## 1. Cas d'accès retenus

Ce sont les cas proposés par le sujet :

| # | Besoin | Exemple de question | Type d'accès |
|---|---|---|---|
| 1 | Retrouver un incident par son identifiant | « que s'est-il passé pour `INC-payment-api-2026021514` ? » | `get` |
| 2 | Dernier statut connu d'une application | « comment va `payment-api` au dernier run ? » | `get` (+ versions précédentes) |
| 3 | Événements récents d'une application | « les 10 dernières erreurs de `billing-worker` » | `scan` sur un préfixe |
| 4 | Retrouver une requête | « que s'est-il passé pour `req-20260215-00001234` ? » | `get` |
| 5 | Dépassements SLA récents | « quelles applis ont dépassé leur SLA ces dernières heures ? » | `scan` depuis le début de la table |

## 2. Tables

Namespace `dora`. Une seule famille de colonnes par table, avec un nom d'une lettre
(le nom de famille est stocké dans chaque cellule, un nom court économise de la place).

| Table | Cas d'accès | RowKey | Famille | Volume prévu |
|---|---|---|---|---|
| `dora:incidents` | retrouver un incident par id | `incident_id` | `i` | quelques centaines |
| `dora:app_status` | dernier statut d'une appli | `app_id` | `s` (VERSIONS => 5) | 12 lignes |
| `dora:app_events` | événements récents d'une appli | `app_id#reverse_ts#event_id` | `e` | 7 derniers jours, WARN, ERROR et SLA seulement |
| `dora:requests` | retrouver une requête | `request_id` | `r` | 7 derniers jours, colonnes minimales |
| `dora:sla_recent` | dépassements SLA récents | `reverse_hour#app_id` | `m` | 1 ligne par heure et par appli |

### 2.1 `dora:incidents`

- **RowKey** : `incident_id`, de la forme `INC-<app_id>-<yyyyMMddHH>` (calculé par Spark, voir `docs/schemas.md`).
  L'accès se fait toujours par l'identifiant exact, donc un `get` direct.
- **Famille `i`** : `app_id`, `team_id`, `start_ts`, `end_ts`, `duration_h`, `nb_events`, `error_rate`, `p95_rt`, `sla_ms`,
  `top_error_code`, `top_dependency`, `build_version`, `deployment_id`, `priority`, `hdfs_path`.
- `hdfs_path` pointe vers la partition `processed/logs_enriched/event_date=...` pour retrouver tous les logs de l'incident.

### 2.2 `dora:app_status`

- **RowKey** : `app_id` (12 lignes seulement).
- **Famille `s`** avec `VERSIONS => 5` : chaque run écrit une nouvelle version, on garde donc l'historique des 5 derniers statuts
  sans changer de RowKey. Un `get` simple renvoie le dernier, `get ... {VERSIONS => 5}` renvoie l'historique.
- Colonnes : `last_event_ts`, `last_severity`, `last_status_code`, `last_build_version`, et le KPI du dernier jour
  (`kpi_date`, `nb_events`, `error_rate`, `p95_rt`, `sla_breach_rate`, `availability`, `availability_ok`), plus `run_id` et `hive_partition`.
- Cette table n'est **jamais vidée** entre deux runs, sinon on perd l'historique des versions.

### 2.3 `dora:app_events`

- **RowKey** : `app_id#reverse_ts#event_id`
  - `app_id` en tête : tous les événements d'une appli sont contigus, un scan sur le préfixe `payment-api#` suffit ;
  - `reverse_ts = 9999999999 − epoch_seconds`, sur 10 chiffres : l'événement le plus récent a la plus petite valeur, donc il sort **en premier** au scan ;
  - `event_id` à la fin : rend la clé unique quand deux événements ont la même seconde.
- **Famille `e`** : `event_ts`, `severity`, `status_code`, `response_time_ms`, `sla_ms`, `is_sla_breach`, `error_code`,
  `dependency`, `endpoint`, `request_id`, `build_version`, `hdfs_path`.
- On ne garde que les événements utiles : `severity` WARN ou ERROR, ou dépassement de SLA, sur les 7 derniers jours.
- Pré-split prévu sur `['d', 'i', 'n', 'r']` pour répartir les 12 applications sur 5 régions dès la création.

Exemple de scan (`$` est le caractère juste après `#` en ASCII, donc la borne de fin du préfixe) :

```text
scan 'dora:app_events', {STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 10}
```

### 2.4 `dora:requests`

- **RowKey** : `request_id` (`req-YYYYMMDD-nnnnnnnn`), recherche exacte par `get`.
- **Famille `r`** avec peu de colonnes : `event_id`, `event_ts`, `app_id`, `endpoint`, `status_code`, `response_time_ms`,
  `severity`, `error_code`, `trace_id`, `hdfs_path`.
- Seulement les 7 derniers jours : pour une requête plus ancienne, on passe par Hive (`dora.logs_enriched` filtrée par `event_date`, la date est dans le `request_id`).

### 2.5 `dora:sla_recent`

- **RowKey** : `reverse_hour#app_id`, avec `reverse_hour = 9999999999 − epoch_seconds de l'heure` (même principe que `reverse_ts`).
  Un `scan` sans borne donne directement les heures les plus récentes, toutes applis confondues.
- **Famille `m`** : `hour_ts`, `app_id`, `team_id`, `nb_events`, `nb_sla_breach`, `sla_breach_rate`, `p95_rt`, `sla_ms`, `hive_partition`.
- Une ligne par heure et par appli sur les 7 derniers jours, au plus 7 × 24 × 12 = 2 016 lignes.

## 3. Alimentation (prévue)

1. Spark (`spark/dora/hbase_export.py`) prépare un DataFrame `(rowkey, colonnes...)` par table et l'écrit en TSV
   dans `processed/hbase_export/<table>/`.
2. `scripts/04_load_hbase.sh` crée les tables manquantes (`hbase/01_create_tables.hbase`) puis charge chaque TSV avec `ImportTsv`.
3. « 7 derniers jours » = les 7 jours avant la **dernière date du jeu** (`max(event_date)`), pas avant aujourd'hui :
   les données s'arrêtent au 28/02/2026.

## 4. Liens avec HDFS et Hive

Chaque ligne HBase garde un lien vers la donnée complète :

- `hdfs_path` : chemin de la partition `processed/logs_enriched/event_date=YYYY-MM-DD` ;
- `hive_partition` : table et partition Hive correspondante (ex. `dora.kpi_app_daily / event_month=2026-02`).

HBase répond vite à « quoi », Hive et HDFS gardent le détail complet.

## 5. Premières limites (à détailler)

- Pas d'index secondaire : on ne peut chercher que par RowKey ou par préfixe de RowKey.
- RowKey qui commence par une valeur croissante (`request_id` daté, `reverse_hour`) : risque de hotspot sur une région à l'écriture.
- Les données ne sont fraîches qu'au dernier run du batch (pas de temps réel).
