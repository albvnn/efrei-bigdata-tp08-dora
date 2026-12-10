---
marp: true
paginate: true
title: Projet 08 DORA – industrialisation
---

# Projet 08 – DORA

**Industrialisation d'une chaîne Big Data sur des logs applicatifs**

HDFS · Spark · Hive · HBase

Alban · Mathieu · Noah – EFREI, décembre 2026

---

## 1. Contexte et objectif

- 12 applications, 6 équipes, des logs applicatifs au format CSV
- Jeu Docker : **900 000 lignes**, 90 jours (01/12/2025 → 28/02/2026), 10 000 lignes par jour
- 6 référentiels : applications, équipes, budgets, services, SLA, déploiements

**Objectif** : une chaîne relançable de bout en bout qui

- range les données dans un data lake HDFS
- contrôle, enrichit et agrège avec Spark
- expose les résultats dans Hive, et des accès rapides dans HBase
- garde une trace de chaque run (rejets, résumé d'exécution)

`./scripts/run_all.sh` : une commande, du CSV brut jusqu'à HBase.

---

## 2. Architecture

```text
datalake/ (CSV fourni)
   │  01_load_hdfs.sh
   ▼
HDFS  raw/ ── reference/
   │  02_run_spark.sh  (dora_pipeline.py)
   ▼
qualité ──► audit/rejects + audit/runs
   │
enrichissement ──► processed/logs_enriched  (Parquet, par event_date)
   ├─► kpi_app_daily · kpi_team_daily · incidents · dora_metrics
   └─► hbase_export (TSV)
          │                     │
   03_create_hive.sh      04_load_hbase.sh
          ▼                     ▼
   Hive : tables externes   HBase : 5 tables d'accès rapide
```

Mêmes scripts sur Docker et sur le cluster : tout passe par `conf/env.sh` (`ROOT`, `SPARK_MASTER=yarn`, `BEELINE_URL`).

---

## 3. HDFS : zones et partitionnement

| Zone | Organisation | Pourquoi |
|---|---|---|
| `raw/` | `year=/month=/day=`, jamais réécrite | imposé par la source, lu tel quel par Hive |
| `processed/logs_enriched` | `event_date=`, **1 fichier par jour** | presque toutes les requêtes filtrent par date |
| KPIs, incidents | `event_month=` | petites tables : 3 fichiers au lieu de 90 petits |
| `audit/` | `run_id=` | historique de chaque exécution |

- **Pas de partition par `app_id`** : 90 × 12 = 1 080 petits fichiers. À la place, tri par `app_id` dans chaque fichier.
- Format **Parquet + snappy** : colonnes, compression, lu nativement par Spark et Hive.
- Résultat mesuré : **90 fichiers** pour `logs_enriched` (89 Mo), 3 pour chaque table agrégée.

---

## 4. Spark : qualité des données

8 règles de **rejet** (ligne écrite dans `audit/rejects` avec son motif) :
`CORRUPT_LINE`, `MISSING_REQUIRED`, `INVALID_STATUS`, `NEGATIVE_VALUE`, `INVALID_SEVERITY`, `DATE_MISMATCH`, `UNKNOWN_APP`, `DUPLICATE_EVENT`

5 **alertes** (ligne gardée, cas compté) :

| Alerte | Jeu fourni |
|---|---:|
| `EVENT_BEFORE_DEPLOY` | 428 554 (47,6 %) |
| `ERROR_WITHOUT_CODE` | 35 647 |
| `SLA_FLAG_MISMATCH`, `TEAM_MISMATCH`, `UNKNOWN_DEPLOYMENT` | 0 |

- Jeu fourni : **0 rejet**. Jeu de test (`--with-quality-samples`) : 24 lignes → **18 rejets**, les 8 motifs couverts.
- `EVENT_BEFORE_DEPLOY` reste une alerte : en faire un rejet ferait perdre la moitié des données.
- Résumé d'exécution écrit **même si le run plante** (Parquet pour Hive + JSON lisible).

---

## 5. Spark : enrichissement et performance

- Jointures **left en broadcast** sur les 6 référentiels (48 lignes au plus) : aucun shuffle des logs
- Contrôle : clés de référentiel uniques et **même nombre de lignes avant et après** (900 000 = 900 000)
- `shuffle.partitions` = 24 au lieu de 200, **AQE** activé
- `cache()` du DataFrame enrichi, relu par les KPIs, les incidents et l'export HBase
- `repartition("event_date")` avant l'écriture : 1 fichier par jour
- `partitionOverwriteMode=dynamic` : relancer un seul jour n'efface pas les autres

**Pipeline Spark dans Docker : 900 000 lignes en 58,5 s**

`run_all.sh` complet (HDFS → Spark → Hive → HBase → contrôle) : environ 3 min, dont 94 s pour les 5 imports HBase

---

## 6. Hive : tables externes et pruning

- Toutes les tables sont **EXTERNAL** : un `DROP TABLE` ne supprime pas les fichiers
- `MSCK REPAIR TABLE ... SYNC PARTITIONS` déclare les dossiers comme partitions
- `check_hive_partitions.sh` compare `SHOW PARTITIONS` et les dossiers HDFS, code retour 1 en cas d'écart

**Requête q05, même question deux fois (15/01/2026) :**

| Filtre | Partitions lues |
|---|---:|
| `year='2026' AND month='01' AND day='15'` | **1** |
| `event_date = DATE '2026-01-15'` (colonne normale de `logs_raw`) | **90** |

Même résultat (10 000 événements, 772 en 5xx), 90 fois plus de fichiers lus : 16,4 s contre 18,2 s.
L'écart reste faible sur ce volume, presque tout le temps part dans le lancement du job MapReduce.

→ `logs_enriched` est partitionnée directement par `event_date` : même pruning en filtrant sur la date.

---

## 7. HBase : accès rapides

| Table | RowKey | Lignes |
|---|---|---:|
| `incidents` | `INC-<app_id>-<yyyyMMddHH>` | 149 |
| `app_status` | `app_id` (5 versions = 5 derniers runs) | 12 |
| `app_events` | `app_id#reverse_ts#event_id` | 27 126 |
| `requests` | `request_id` | 70 000 |
| `sla_recent` | `reverse_hour#app_id` | 2 016 |

- `reverse_ts = 9999999999 − epoch` : le plus récent sort en premier au scan
- Lecture en 10 à 270 ms, contre 15 à 100 s pour une requête Hive dans le conteneur
- **≈ 99 000 lignes contre 900 000 logs** : seulement les 7 derniers jours et les colonnes utiles
- Une famille d'une lettre par table, pré-split de `app_events` en 5 régions
- Chaque ligne garde `hdfs_path` ou `hive_partition` : lien vers la donnée complète

---

## 8. Résultats

- **149 incidents** détectés par écart à la baseline de chaque appli (et non par rapport au SLA)
  - **35 journées anormales**, toujours aux mêmes dates : `payment-api` le 7 (et le 17/01), `billing-worker` le 5, le 13 et le 25…
  - 114 heures anormales : surtout du bruit sur de petits échantillons (20 à 45 appels par heure)
- **À traiter en premier** : `payment-api` (critique, 8,35 % de 5xx, 14 incidents P1) et l'équipe Payments (327 h en incident)
- **SLA** : 29,7 % des appels dépassent le SLA, pour **toutes** les applis ; p95 entre 3,2 et 3,4 × le SLA
  (payment-api : SLA 250 ms, p95 845 ms). Flag fourni et recalcul : 0 écart
- **Disponibilité** (100 − % de 5xx) entre **91,6 % et 92,4 %**, sous la cible (99 à 99,5 %) partout
- **Déploiements** : 17 % suivis d'un incident dans les 24 h, mais ils n'expliquent pas les pics ; `canary` se comporte le mieux

| Stratégie | Déploiements | Échec |
|---|---:|---:|
| canary | 13 | 8 % |
| blue_green | 19 | 16 % |
| rolling | 16 | 25 % |

---

## 9. Limites

- **Données synthétiques** : SLA dépassé partout, déploiements tous en janvier alors que les logs couvrent 3 mois
- **Seuils d'incident** calibrés à la main (3σ par heure, 2σ par jour)
- **Lead time** des métriques DORA non calculable : pas de date de commit
- **Batch uniquement** : HBase n'est à jour qu'après un run complet
- **HBase** : pas d'index secondaire, risque de hotspot sur les clés séquentielles, fenêtre de 7 jours gérée par Spark (pas de TTL)
- **Alertes** gardées dans les calculs telles quelles

---

## 10. Démo

1. Arborescence HDFS, lancement de `02_run_spark.sh --with-quality-samples`
2. Résumé d'exécution et rejets (`audit/`)
3. `logs_enriched`, KPIs et incidents dans Hive (q03, q04), métriques DORA
4. q05 avec et sans partition (`EXPLAIN DEPENDENCY`), contrôle Hive / HDFS
5. HBase : `get` d'un incident, dernier statut, scan des événements récents, `hdfs_path` vers HDFS

**Questions ?**
