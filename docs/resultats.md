# Résultats d'exécution

Sorties d'un run complet de la chaîne sur le jeu Docker (90 jours, du 01/12/2025 au 28/02/2026, 900 000 logs).
Tout ce qui suit a été relevé après le run `20261210_183250`, lancé avec :

```bash
SPARK_MASTER="local[2]" SPARK_DRIVER_MEMORY=900m ./scripts/run_all.sh
```

`local[2]` et 900 Mo de driver : dans le conteneur, Hadoop, Hive et HBase tournent en même temps que Spark
et la mémoire de Docker est limitée. Avec les valeurs par défaut (`local[*]`, 2 Go), le driver Spark se fait tuer
par manque de mémoire. Sur le cluster, les valeurs par défaut conviennent.

## 1. Déroulé du run

Sortie de fin de `run_all.sh` :

| Étape | Script | Durée |
|---|---|---:|
| Vérification des services | `00_check_env.sh` | 6 s |
| Chargement HDFS | `01_load_hdfs.sh` | 4 s |
| Pipeline Spark | `02_run_spark.sh` | 61 s |
| Tables Hive (création + `MSCK REPAIR`) | `03_create_hive.sh` | 6 s |
| Chargement HBase (5 imports `ImportTsv`) | `04_load_hbase.sh` | 94 s |
| Contrôle des partitions Hive / HDFS | `check_hive_partitions.sh` | 13 s |
| **Total** | | **184 s** |

Le chargement HDFS ne recopie rien quand les fichiers sont déjà là. HBase est l'étape la plus longue :
chaque `ImportTsv` est un job MapReduce, et c'est le lancement des jobs qui prend le temps, pas le volume.

## 2. Résumé d'exécution (audit)

Extrait de `audit/runs/run_id=20261210_183250/_resume.json` (même contenu dans la table `dora.audit_runs`) :

| Compteur | Valeur |
|---|---:|
| statut | `SUCCESS` |
| durée du pipeline Spark | 58,5 s |
| `rows_read` | 900 000 |
| `rows_valid` | 900 000 |
| `rows_rejected` | 0 |
| `rows_enriched` | 900 000 |

Aucun rejet sur le jeu fourni : il est propre au sens des règles de rejet. Les règles sont vérifiées avec
`--with-quality-samples`, qui ajoute 24 lignes de test : 18 rejets, tous les motifs représentés
(détail dans `docs/qualite_audit.md`).

Alertes (lignes gardées, juste comptées) :

| Alerte | Lignes |
|---|---:|
| `SLA_FLAG_MISMATCH` | 0 |
| `ERROR_WITHOUT_CODE` | 35 647 |
| `UNKNOWN_DEPLOYMENT` | 0 |
| `TEAM_MISMATCH` | 0 |
| `EVENT_BEFORE_DEPLOY` | 428 554 |

Sorties écrites par le run :

| Sortie | Lignes | Fichiers | Taille |
|---|---:|---:|---:|
| `audit/rejects/run_id=…` | 0 | 1 | 0 Mo |
| `processed/logs_enriched` | 900 000 | 90 | 88,9 Mo |
| `processed/kpi_app_daily` | 1 080 | 3 | 0,08 Mo |
| `processed/kpi_team_daily` | 540 | 3 | 0,04 Mo |
| `processed/incidents` | 149 | 3 | 0,03 Mo |
| `processed/dora_metrics` | 12 | 1 | 0,01 Mo |
| `processed/dora_deployments` | 48 | 1 | 0,01 Mo |
| `processed/hbase_export/incidents` | 149 | 1 | 0,04 Mo |
| `processed/hbase_export/app_status` | 12 | 1 | 0 Mo |
| `processed/hbase_export/app_events` | 27 126 | 1 | 6,07 Mo |
| `processed/hbase_export/requests` | 70 000 | 1 | 14,0 Mo |
| `processed/hbase_export/sla_recent` | 2 016 | 1 | 0,27 Mo |

Un fichier par partition partout : pas de petits fichiers (voir `docs/partitionnement.md`).

## 3. HDFS

`hdfs dfs -count -h` par zone :

| Zone | Dossiers | Fichiers | Taille |
|---|---:|---:|---:|
| `raw` | 101 | 91 | 292,7 Mo |
| `reference` | 7 | 6 | 6,0 Ko |
| `processed` | 112 | 113 | 104,4 Mo |
| `audit` | 16 | 30 | 104,5 Ko |

`raw` : 90 fichiers CSV de logs (un par jour) + le fichier de lignes de test dans `raw/quality_samples`.

`hdfs dfs -du -h` sur `processed` :

| Dossier | Taille |
|---|---:|
| `logs_enriched` (90 dossiers `event_date=…`) | 84,8 Mo |
| `hbase_export` (5 dossiers, TSV) | 19,4 Mo |
| `kpi_app_daily` (3 dossiers `event_month=…`) | 80,2 Ko |
| `kpi_team_daily` (3 dossiers `event_month=…`) | 42,5 Ko |
| `incidents` (3 dossiers `event_month=…`) | 26,3 Ko |
| `dora_deployments` | 6,2 Ko |
| `dora_metrics` | 5,4 Ko |

Les 293 Mo de CSV deviennent 85 Mo de Parquet snappy pour `logs_enriched`, alors que la table a 50 colonnes
au lieu de 30 (les colonnes ajoutées par les référentiels se répètent beaucoup et se compressent très bien).

Exemple de partition (`hdfs dfs -ls -R processed/incidents`) :

```text
processed/incidents/event_month=2025-12/part-00000-….snappy.parquet    9 219 octets
processed/incidents/event_month=2026-01/part-00000-….snappy.parquet    8 853 octets
processed/incidents/event_month=2026-02/part-00000-….snappy.parquet    8 871 octets
```

## 4. Hive

### Tables

`SHOW TABLES IN dora` :

```text
audit_rejects      dora_metrics       kpi_team_daily     ref_applications   ref_services       ref_teams
audit_runs         incidents          logs_enriched      ref_deployments    ref_sla_contracts
dora_deployments   kpi_app_daily      logs_raw           ref_team_budgets
```

### Partitions

Rapport de `check_hive_partitions.sh` (comparaison `SHOW PARTITIONS` / dossiers HDFS) :

| Table | Partitions Hive | Dossiers HDFS | Résultat |
|---|---:|---:|---|
| `logs_raw` | 90 | 90 | OK |
| `logs_enriched` | 90 | 90 | OK |
| `kpi_app_daily` | 3 | 3 | OK |
| `kpi_team_daily` | 3 | 3 | OK |
| `incidents` | 3 | 3 | OK |
| `audit_rejects` | 8 | 8 | OK |
| `audit_runs` | 4 | 4 | OK |

(`audit_*` : un dossier par run, ceux des runs de test précédents sont gardés.)

Extrait de `SHOW PARTITIONS dora.logs_raw` :

```text
year=2025/month=12/day=01
year=2025/month=12/day=02
...
year=2026/month=02/day=28
```

### q01 : volume par jour (`hive/queries/q01_volume_par_jour.sql`)

10 000 événements chaque jour, les 90 jours. Total par mois :

| year | month | nb_jours | nb_events | moy_par_jour |
|---|---|---:|---:|---:|
| 2025 | 12 | 31 | 310 000 | 10 000 |
| 2026 | 01 | 31 | 310 000 | 10 000 |
| 2026 | 02 | 28 | 280 000 | 10 000 |

Contrôle des jours à plus de 10 % de la moyenne : aucune ligne.

### q02 : applications en erreur (`q02_applis_en_erreur.sql`)

| app_id | criticality | nb_events | nb_5xx | % 5xx | nb_4xx | % 4xx |
|---|---|---:|---:|---:|---:|---:|
| payment-api | critical | 74 785 | 6 247 | 8,35 | 8 994 | 12,03 |
| ticketing-api | medium | 74 972 | 6 222 | 8,30 | 8 983 | 11,98 |
| risk-engine | critical | 75 596 | 6 084 | 8,05 | 9 079 | 12,01 |
| datalake-ingest | high | 75 040 | 6 034 | 8,04 | 9 117 | 12,15 |
| fraud-detector | high | 75 333 | 6 014 | 7,98 | 9 169 | 12,17 |
| notification-api | medium | 74 929 | 5 959 | 7,95 | 9 023 | 12,04 |
| billing-worker | high | 74 012 | 5 958 | 8,05 | 8 979 | 12,13 |
| auth-service | critical | 74 514 | 5 875 | 7,88 | 9 037 | 12,13 |
| crm-sync | low | 75 587 | 5 874 | 7,77 | 9 214 | 12,19 |
| metrics-api | medium | 74 913 | 5 827 | 7,78 | 9 116 | 12,17 |
| mobile-backend | high | 75 472 | 5 813 | 7,70 | 9 091 | 12,05 |
| identity-portal | medium | 74 847 | 5 712 | 7,63 | 9 002 | 12,03 |

5xx par code d'erreur (71 619 au total) :

| error_code | nb_5xx | part |
|---|---:|---:|
| (sans code) | 35 647 | 49,77 % |
| TIMEOUT | 9 013 | 12,58 % |
| DEPENDENCY_DOWN | 9 003 | 12,57 % |
| HTTP_500 | 8 983 | 12,54 % |
| VALIDATION_ERROR | 8 973 | 12,53 % |

5xx par dépendance : de 7,90 % (kafka, none) à 8,10 % (redis), aucune dépendance ne se détache.

### q03 : dépassements de SLA (`q03_depassements_sla.sql`)

| app_id | sla_ms | nb_events | nb_sla_breach | % |
|---|---:|---:|---:|---:|
| mobile-backend | 500 | 75 472 | 22 679 | 30,05 |
| risk-engine | 250 | 75 596 | 22 592 | 29,89 |
| ticketing-api | 900 | 74 972 | 22 405 | 29,88 |
| metrics-api | 900 | 74 913 | 22 383 | 29,88 |
| datalake-ingest | 500 | 75 040 | 22 394 | 29,84 |
| fraud-detector | 500 | 75 333 | 22 399 | 29,73 |
| payment-api | 250 | 74 785 | 22 193 | 29,68 |
| billing-worker | 500 | 74 012 | 21 953 | 29,66 |
| crm-sync | 1 500 | 75 587 | 22 368 | 29,59 |
| auth-service | 250 | 74 514 | 21 952 | 29,46 |
| identity-portal | 900 | 74 847 | 22 041 | 29,45 |
| notification-api | 900 | 74 929 | 21 790 | 29,08 |

Par mois : 29,69 % / 29,70 % / 29,67 %. Flag `is_sla_breach` fourni contre recalcul : 267 149 des deux côtés, 0 écart.
p95 entre 3,2 et 3,4 fois le SLA pour toutes les applis (payment-api : SLA 250 ms, p95 845 ms).

### q04 : indicateurs par équipe (`q04_indicateurs_equipe.sql`)

| Équipe | 5xx | SLA dépassé | p95 moyen | dispo | cible | incidents | P1 | heures | coût période | coût / incident |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Mobile | 7,83 % | 29,57 % | 2 061 ms | 92,17 % | 99,0 | 29 | 0 | 190 | 73 973 € | 2 551 € |
| Payments | 8,20 % | 29,67 % | 1 098 ms | 91,80 % | 99,5 | 28 | 14 | 327 | 103 562 € | 3 699 € |
| Data Platform | 7,91 % | 29,86 % | 2 048 ms | 92,09 % | 99,0 | 28 | 0 | 78 | 150 411 € | 5 372 € |
| Risk | 8,02 % | 29,81 % | 1 080 ms | 91,98 % | 99,5 | 24 | 13 | 93 | 128 219 € | 5 342 € |
| Identity | 7,76 % | 29,45 % | 1 338 ms | 92,24 % | 99,5 | 23 | 7 | 161 | 88 767 € | 3 859 € |
| Support | 8,03 % | 29,74 % | 3 575 ms | 91,97 % | 99,0 | 17 | 0 | 113 | 44 384 € | 2 611 € |

Disponibilité par appli : de 91,64 % (payment-api, pire jour 89,25 %) à 92,37 % (identity-portal).
Aucune appli n'atteint sa cible, aucun jour (0/90 partout).

### q05 : partition pruning (`q05_partition_vs_full_scan.sql`)

Même question (événements et 5xx du 15/01/2026) posée de plusieurs façons :

| Requête | Filtre | Partitions lues (`EXPLAIN DEPENDENCY`) | Résultat | Durée beeline |
|---|---|---:|---|---:|
| A | `logs_raw`, `year/month/day` | 1 | 10 000 / 772 | 16,4 s |
| B | `logs_raw`, `event_date` (colonne normale) | 90 | 10 000 / 772 | 18,2 s |
| C | `logs_enriched`, `event_date` (partition) | 1 | 10 000 / 772 | 16,7 s |
| D | `logs_enriched`, `event_date` + `app_id` | 1 | 835 / 58 | 16,8 s |
| E | `logs_enriched`, `app_id` seul | 90 | 74 785 / 6 247 | 18,7 s |

Les résultats sont identiques avec ou sans pruning, seul le nombre de partitions lues change (1 contre 90).
Les durées restent proches : sur ce volume, presque tout le temps est pris par le lancement du job MapReduce.

## 5. HBase

Nombre de lignes par table après `04_load_hbase.sh` :

| Table | Lignes | Contenu |
|---|---:|---|
| `dora:incidents` | 149 | tous les incidents |
| `dora:app_status` | 12 | dernier statut de chaque appli |
| `dora:app_events` | 27 126 | événements WARN / ERROR / SLA dépassé des 7 derniers jours |
| `dora:requests` | 70 000 | requêtes des 7 derniers jours, par `request_id` |
| `dora:sla_recent` | 2 016 | dépassements SLA par heure et par appli, 7 derniers jours |

Moins de 100 000 lignes en tout : HBase ne garde que les accès rapides, pas une copie des 900 000 logs.

Sorties de `hbase/02_demo_queries.hbase` (extraits) :

`get 'dora:incidents', 'INC-payment-api-2026020700'` (pic connu du 7, détecté au niveau du jour) :

```text
 i:detection       value=jour
 i:duration_h      value=24
 i:start_ts        value=2026-02-07T00:00:00
 i:end_ts          value=2026-02-08T00:00:00
 i:error_rate      value=0.1075
 i:p95_rt          value=1062
 i:sla_ms          value=250
 i:priority        value=P1
 i:top_error_code  value=DEPENDENCY_DOWN
 i:top_dependency  value=redis
 i:hdfs_path       value=/user/hadoop/datalake/processed/logs_enriched/event_date=2026-02-07
1 row(s)  Took 0.2714 seconds
```

`get 'dora:app_status', 'payment-api'` (dernier statut) :

```text
 s:kpi_date          value=2026-02-28
 s:error_rate        value=0.081
 s:availability      value=91.9
 s:availability_ok   value=false
 s:p95_rt            value=822
 s:last_event_ts     value=2026-02-28T23:55:22
 s:last_status_code  value=200
 s:run_id            value=20261210_183250
 s:hive_partition    value=dora.kpi_app_daily/event_month=2026-02
1 row(s)  Took 0.0100 seconds
```

`scan 'dora:app_events', {STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 10}` :
les événements sortent du plus récent au plus ancien (rowkey `app_id#reverse_ts#event_id`).

```text
 payment-api#8227677472#c7bab7ff-…  e:event_ts=2026-02-28T23:48:47  e:status_code=200  e:severity=INFO   e:is_sla_breach=true
 payment-api#8227677547#377f5f13-…  e:event_ts=2026-02-28T23:47:32  e:status_code=429  e:severity=WARN   e:error_code=TIMEOUT
 payment-api#8227677742#36a76046-…  e:event_ts=2026-02-28T23:44:17  e:status_code=200  e:severity=INFO   e:is_sla_breach=true
 payment-api#8227678273#ecef4aa3-…  e:event_ts=2026-02-28T23:35:26  e:status_code=502  e:severity=ERROR  e:error_code=VALIDATION_ERROR
 ...
10 row(s)
```

`get 'dora:requests', 'req-20260222-00000011'` :

```text
 r:app_id            value=fraud-detector
 r:endpoint          value=/fraud/check
 r:event_ts          value=2026-02-22T07:11:24
 r:status_code       value=502
 r:severity          value=ERROR
 r:response_time_ms  value=2474
 r:hdfs_path         value=/user/hadoop/datalake/processed/logs_enriched/event_date=2026-02-22
1 row(s)  Took 0.0195 seconds
```

`scan 'dora:sla_recent', {LIMIT => 10}` : la dernière heure (2026-02-28 23:00) sort en premier, une ligne par appli.

```text
 8227680399#auth-service     m:nb_events=32  m:nb_sla_breach=9   m:sla_breach_rate=0.2813  m:p95_rt=314
 8227680399#billing-worker   m:nb_events=33  m:nb_sla_breach=3   m:sla_breach_rate=0.0909  m:p95_rt=534
 8227680399#crm-sync         m:nb_events=30  m:nb_sla_breach=15  m:sla_breach_rate=0.5     m:p95_rt=6098
 8227680399#fraud-detector   m:nb_events=23  m:nb_sla_breach=12  m:sla_breach_rate=0.5217  m:p95_rt=2900
 ...
```

Un `get` répond en 10 à 20 ms (270 ms pour le tout premier, connexion comprise),
contre 15 à 100 s pour une requête Hive dans le conteneur :
c'est la raison de garder ces accès dans HBase.

## 6. Spark : incidents et métriques DORA

Incidents détectés (règles dans `spark/dora/incidents.py`) :

| Détection | P1 | P2 | P3 | Total |
|---|---:|---:|---:|---:|
| heure | 28 | 37 | 49 | 114 |
| jour | 6 | 14 | 15 | 35 |

Les pics connus sont retrouvés au niveau du jour : payment-api les 7 et 17 (P1, `DEPENDENCY_DOWN` sur redis),
billing-worker les 13 et 23 (P2, `TIMEOUT`).

Déploiements par stratégie (`dora_deployments`, 48 déploiements du 05/01 au 20/01/2026) :

| Stratégie | Déploiements | En échec (incident dans les 24 h) | 5xx 24 h avant | 5xx 24 h après |
|---|---:|---:|---:|---:|
| blue_green | 19 | 16 % | 7,89 % | 8,36 % |
| canary | 13 | 8 % | 8,31 % | 7,62 % |
| rolling | 16 | 25 % | 7,86 % | 7,73 % |

L'interprétation de ces chiffres est dans `docs/analyse.md`.
