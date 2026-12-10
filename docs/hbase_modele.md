# Modèle HBase

HBase sert uniquement aux **accès rapides et ciblés** : lecture par clé (`get`) ou petit scan sur un préfixe de clé.
Les analyses (agrégats, filtres sur une période, jointures) restent dans Hive, sur la zone `processed`.

HBase ne contient donc **pas** une copie des 900 000 logs : chaque table répond à un cas d'accès précis,
avec seulement les lignes et les colonnes utiles à ce cas. Le détail complet reste dans HDFS (Parquet) et Hive.

Fichiers :

| Fichier | Rôle |
|---|---|
| `spark/dora/hbase_export.py` | prépare un TSV `(rowkey, colonnes...)` par table dans `processed/hbase_export/<table>/` |
| `hbase/01_create_tables.hbase` | crée le namespace `dora` et les 5 tables (seulement si absentes) |
| `scripts/04_load_hbase.sh` | vide les tables recalculées puis charge les TSV avec `ImportTsv` |
| `hbase/02_demo_queries.hbase` | une requête de démonstration par cas d'accès |

## 1. Cas d'accès retenus

Ce sont les cas proposés par le sujet :

| # | Besoin | Exemple de question | Type d'accès |
|---|---|---|---|
| 1 | Retrouver un incident par son identifiant | « que s'est-il passé pour `INC-payment-api-2026020700` ? » | `get` |
| 2 | Dernier statut connu d'une application | « comment va `payment-api` au dernier run ? » | `get` (+ versions précédentes) |
| 3 | Événements récents d'une application | « les 10 dernières erreurs de `payment-api` » | `scan` sur un préfixe |
| 4 | Retrouver une requête | « que s'est-il passé pour `req-20260222-00000011` ? » | `get` |
| 5 | Dépassements SLA récents | « quelles applis ont dépassé leur SLA ces dernières heures ? » | `scan` depuis le début de la table |

## 2. Tables

Namespace `dora`. **Une seule famille de colonnes par table**, avec un nom d'une lettre :

- toutes les colonnes d'une table sont lues ensemble (on affiche une fiche complète), il n'y a donc aucun intérêt
  à les séparer en plusieurs familles. Chaque famille a ses propres fichiers (HFiles) et sa propre memstore :
  plusieurs familles multiplieraient les fichiers et les flushs pour rien ;
- le nom de famille est répété dans chaque cellule stockée, un nom d'une lettre économise de la place.

Volumes mesurés sur un run complet du jeu Docker (90 jours, 900 000 logs) :

| Table | Cas d'accès | RowKey | Famille | Contenu | Lignes |
|---|---|---|---|---|---:|
| `dora:incidents` | incident par id | `incident_id` | `i` | tous les incidents détectés | 149 |
| `dora:app_status` | dernier statut d'une appli | `app_id` | `s` (VERSIONS => 5) | 1 ligne par appli | 12 |
| `dora:app_events` | événements récents d'une appli | `app_id#reverse_ts#event_id` | `e` | WARN, ERROR ou SLA dépassé, 7 derniers jours | 27 126 |
| `dora:requests` | requête par id | `request_id` | `r` | 7 derniers jours, 10 colonnes | 70 000 |
| `dora:sla_recent` | dépassements SLA récents | `reverse_hour#app_id` | `m` | 1 ligne par heure et par appli, 7 derniers jours | 2 016 |
| **Total** | | | | | **≈ 99 300** |

Soit environ 11 % du nombre de logs, et beaucoup moins en volume : `requests` ne garde que 10 colonnes sur les 50 de `logs_enriched`.

### 2.1 `dora:incidents`

- **RowKey** : `incident_id` = `INC-<app_id>-<yyyyMMddHH>` (calculé par `spark/dora/incidents.py`).
  - L'accès se fait toujours par l'identifiant exact, donc un `get` direct, en une seule lecture.
  - L'identifiant est lisible : on voit l'appli et l'heure de début sans ouvrir la ligne.
  - Commencer par `INC-<app_id>` regroupe aussi les incidents d'une même appli : un scan sur le préfixe `INC-payment-api-`
    liste tous les incidents de `payment-api` dans l'ordre chronologique.
- **Famille `i`** : `app_id`, `team_id`, `start_ts`, `end_ts`, `duration_h`, `detection` (`heure` ou `jour`), `nb_events`,
  `error_rate`, `p95_rt`, `sla_ms`, `top_error_code`, `top_dependency`, `build_version`, `deployment_id`, `priority`, `hdfs_path`.
- Petite table (quelques centaines de lignes) : on garde tous les incidents, pas seulement les 7 derniers jours.

### 2.2 `dora:app_status`

- **RowKey** : `app_id` (12 lignes). C'est la clé naturelle de la question « comment va cette appli ? ».
- **Famille `s`** avec `VERSIONS => 5` : chaque run ajoute une nouvelle version des cellules, sans changer de RowKey.
  - `get 'dora:app_status', 'payment-api'` renvoie le dernier statut ;
  - `get 'dora:app_status', 'payment-api', {COLUMN => 's:error_rate', VERSIONS => 5}` renvoie l'évolution sur les 5 derniers runs.
- Colonnes : dernier événement connu (`last_event_ts`, `last_severity`, `last_status_code`, `last_build_version`),
  KPI du dernier jour (`kpi_date`, `nb_events`, `error_rate`, `p95_rt`, `sla_breach_rate`, `availability`, `availability_ok`),
  plus `run_id` (le run qui a écrit la version) et `hive_partition`.
- Cette table n'est **jamais vidée** par `04_load_hbase.sh`, sinon on perdrait l'historique des versions.

### 2.3 `dora:app_events`

- **RowKey** : `app_id#reverse_ts#event_id`
  - `app_id` en tête : tous les événements d'une appli sont contigus, un scan sur le préfixe suffit
    (`STARTROW => 'payment-api#', STOPROW => 'payment-api$'`, `$` étant le caractère juste après `#` en ASCII) ;
  - `reverse_ts = 9999999999 − epoch_seconds`, sur 10 chiffres : HBase trie les clés par ordre croissant,
    l'événement le plus récent a la plus petite valeur, donc il sort **en premier**. `LIMIT => 10` donne les 10 derniers ;
  - `event_id` à la fin : rend la clé unique quand deux événements d'une appli tombent sur la même seconde.
- **Famille `e`** : `event_ts`, `severity`, `status_code`, `response_time_ms`, `sla_ms`, `is_sla_breach`, `error_code`,
  `dependency`, `endpoint`, `request_id`, `build_version`, `hdfs_path`.
- Filtre à l'export : `severity` WARN ou ERROR, ou SLA dépassé, sur les 7 derniers jours. Les événements « INFO dans les temps »
  n'intéressent pas un exploitant qui regarde ce qui va mal.
- **Pré-split** sur `['d', 'i', 'n', 'r']` : 5 régions dès la création, réparties sur la première lettre de `app_id` :

| Région | Applications |
|---|---|
| début → `d` | auth-service, billing-worker, crm-sync |
| `d` → `i` | datalake-ingest, fraud-detector |
| `i` → `n` | identity-portal, metrics-api, mobile-backend |
| `n` → `r` | notification-api, payment-api |
| `r` → fin | risk-engine, ticketing-api |

  Sans pré-split, toute la table commence dans une seule région, et tout l'import passe par un seul RegionServer.

### 2.4 `dora:requests`

- **RowKey** : `request_id` (`req-YYYYMMDD-nnnnnnnn`), recherche exacte par `get`.
- **Famille `r`** avec 10 colonnes seulement : `event_id`, `event_ts`, `app_id`, `endpoint`, `status_code`, `response_time_ms`,
  `severity`, `error_code`, `trace_id`, `hdfs_path`. C'est la fiche « que s'est-il passé ? », le reste est dans Hive.
- Seulement les 7 derniers jours. Pour une requête plus ancienne, la date est dans le `request_id` :
  `SELECT * FROM dora.logs_enriched WHERE event_date = '2026-01-15' AND request_id = 'req-20260115-...'` ne lit qu'une partition.

### 2.5 `dora:sla_recent`

- **RowKey** : `reverse_hour#app_id`, avec `reverse_hour = 9999999999 − epoch_seconds` du début de l'heure.
  - Le temps est en tête, car la question porte sur « les dernières heures, toutes applis confondues » :
    un `scan {LIMIT => 10}` sans borne donne directement l'heure la plus récente ;
  - `app_id` à la fin rend la clé unique et permet un scan sur une heure précise (préfixe `8227680399#` = 28/02/2026 23 h UTC).
- **Famille `m`** : `hour_ts`, `app_id`, `team_id`, `nb_events`, `nb_sla_breach`, `sla_breach_rate`, `p95_rt`, `sla_ms`, `hive_partition`.
- 7 × 24 × 12 = 2 016 lignes au plus. Toutes les heures sont gardées, même sans dépassement : sur ce jeu,
  environ 30 % des appels dépassent leur SLA pour toutes les applis, chaque heure aurait de toute façon des dépassements.

## 3. Alimentation

1. **Spark** (`hbase_export.py`, appelé par le pipeline sauf avec `--skip-hbase-export`) construit un DataFrame `(rowkey, colonnes...)`
   par table et l'écrit en TSV dans `processed/hbase_export/<table>/` (1 fichier par table). Le nombre de lignes de chaque export
   est ajouté au résumé d'exécution (`audit/runs/`).
2. **`04_load_hbase.sh`** :
   - lance `01_create_tables.hbase` (crée seulement ce qui manque) ;
   - vérifie que chaque TSV a le nombre de colonnes attendu (garde-fou si l'export Spark change) ;
   - vide `incidents`, `app_events`, `requests` et `sla_recent` avec `truncate_preserve`, qui garde les pré-splits ;
   - charge chaque table avec `ImportTsv` (job MapReduce sur YARN), sans créer de cellule pour les champs vides ;
   - affiche un `count` par table.
3. **« 7 derniers jours »** = les 7 jours qui finissent à la **dernière date du jeu** (`max(event_date)`, ici le 28/02/2026),
   pas à la date du jour : sinon les tables seraient vides, les données s'arrêtant en février 2026.

## 4. Liens avec HDFS et Hive

Chaque ligne HBase garde un lien vers la donnée complète :

- `hdfs_path` (incidents, app_events, requests) : partition `processed/logs_enriched/event_date=YYYY-MM-DD` ;
- `hive_partition` (app_status, sla_recent) : table et partition Hive, par exemple `dora.kpi_app_daily/event_month=2026-02`.

Exemple de parcours : `get` d'un incident dans HBase → `hdfs_path` donne le jour →
`SELECT ... FROM dora.logs_enriched WHERE event_date = '2026-02-07' AND app_id = 'payment-api'` ne lit qu'une partition.
HBase répond vite à « quoi », Hive et HDFS gardent le détail.

## 5. Limites

- **Pas d'index secondaire** : on ne cherche que par RowKey ou par préfixe de RowKey. « Tous les incidents P1 » ou
  « toutes les requêtes en 503 » demandent un scan complet de la table : ces questions passent par Hive.
- **Hotspot à l'écriture** : `request_id` est séquentiel dans une journée (`req-YYYYMMDD-00000000`, `...01`...) et `reverse_hour`
  met le temps en tête. Des écritures en continu iraient toutes dans la même région. Ici le chargement est un batch
  de quelques dizaines de milliers de lignes, ce n'est pas gênant. En temps réel, il faudrait saler la clé
  (préfixe = hash modulo N), au prix de N scans pour relire une plage.
- **Pas de TTL HBase** : le TTL se base sur l'heure d'insertion de la cellule, pas sur la date métier de l'événement.
  Rechargées aujourd'hui, des données de février seraient toutes « neuves ». La fenêtre de 7 jours est donc appliquée
  par Spark à l'export, et l'ancien contenu est purgé par `truncate_preserve` avant chaque import.
- **Fraîcheur liée au batch** : HBase n'est à jour qu'après un run complet (Spark puis import). Pas de temps réel.
- **Fenêtre relative au jeu** : « 7 derniers jours » est relatif à la dernière date présente dans les données, pas à aujourd'hui.
- **Historique limité** : `app_status` garde 5 versions. Pour un historique plus long, il faut passer par `dora.kpi_app_daily`.
- **Vidage puis import** : entre le `truncate_preserve` et la fin de l'import, les 4 tables recalculées sont vides ou partielles.
  Une solution serait d'écrire dans une nouvelle table puis de basculer, ce qui est hors du périmètre du projet.
