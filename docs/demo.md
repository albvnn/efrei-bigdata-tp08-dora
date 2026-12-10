# Démo de 10 minutes

Déroulé de la démonstration live, avec les commandes exactes. Toutes ont été testées dans le conteneur `tp-hadoop`
avec les durées indiquées.

## Avant la démo (à faire avant d'arriver)

1. Conteneur démarré et `healthy`, projet copié dans `~/tp08` (voir README), et les autres conteneurs Docker arrêtés
   (Spark, Hive et HBase se partagent la mémoire du conteneur).
2. Un run complet déjà passé, pour que Hive et HBase soient remplis :

   ```bash
   cd ~/tp08 && ./scripts/run_all.sh
   ```

3. Un data lake séparé pour montrer les rejets **sans toucher aux vraies sorties**. Un run avec `--with-quality-samples`
   sur le vrai data lake ajouterait les 6 lignes de test gardées dans les KPIs (dont une équipe `team_inconnue`) :

   ```bash
   ROOT=/user/hadoop/datalake_demo ./scripts/01_load_hdfs.sh
   ```

   (~15 s : même chargement que le vrai, dans un autre dossier HDFS)

4. Trois terminaux ouverts dans le conteneur (`docker exec -it -u hadoop tp-hadoop bash`), dans `~/tp08`, avec `source conf/env.sh` :
   - terminal 1 : Spark ;
   - terminal 2 : HDFS et Hive (`beeline -u "$BEELINE_URL" -n hadoop` déjà connecté) ;
   - terminal 3 : `hbase shell` déjà ouvert.
5. Les slides ouvertes, et des captures d'écran des résultats en secours (`docs/resultats.md` contient déjà tous les chiffres).

Si Spark manque de mémoire pendant la démo : `SPARK_MASTER="local[2]" SPARK_DRIVER_MEMORY=900m` devant la commande,
`700m` en dernier recours.

## Déroulé

| Temps | Qui | Contenu |
|---|---|---|
| 0:00–1:00 | Alban | contexte et architecture |
| 1:00–3:30 | Alban | HDFS, lancement Spark, résumé d'exécution, rejets |
| 3:30–6:30 | Mathieu | `logs_enriched` partitionné, KPIs et incidents dans Hive, métriques DORA |
| 6:30–8:30 | Noah | partition pruning, contrôle des partitions Hive / HDFS |
| 8:30–10:00 | Noah | HBase : incident, statut, événements récents, lien vers HDFS |

### 0:00–1:00 Contexte et architecture (Alban, slides)

- 900 000 logs de 12 applications sur 90 jours, 6 référentiels. Question : quelles applis et équipes vont mal,
  et est-ce que les déploiements cassent quelque chose ?
- Schéma de `docs/architecture.md` : `raw` (jamais modifié) → Spark → `processed` + `audit` → Hive (SQL) et HBase (accès par clé).
- Une seule commande relance tout : `run_all.sh`, environ 3 min 30.

### 1:00–3:30 HDFS, Spark et qualité (Alban)

**Terminal 1, en premier** (le run dure ~1 min, on parle pendant ce temps) :

```bash
ROOT=/user/hadoop/datalake_demo ./scripts/02_run_spark.sh --with-quality-samples --skip-hbase-export --run-id demo_qualite
```

**Terminal 2, pendant le run** : les zones du data lake.

```bash
hdfs dfs -ls $ROOT
hdfs dfs -ls $ROOT/raw/application_logs/year=2026/month=02 | head -4
hdfs dfs -count -h $ROOT/raw $ROOT/processed/*
```

À dire :
- `raw` garde l'organisation fournie, un CSV par jour (~3,4 Mo) ;
- `processed/logs_enriched` : 90 dossiers `event_date=`, un fichier Parquet par jour, 85 Mo au lieu de 293 Mo de CSV ;
- KPIs et incidents : un fichier par mois, pas de petits fichiers.

**Fin du run (terminal 1)** : le résumé s'affiche.

```text
===== run demo_qualite : SUCCESS en 57.3 s =====
rows_read           900024
rows_valid          900006
rows_rejected           18
```

À dire : 900 000 lignes fournies + 24 lignes de test ; le jeu fourni a 0 rejet, les 18 rejets viennent toutes du jeu de test
et couvrent les 8 règles. Valides + rejetées = lues, le pipeline le vérifie.

**Le résumé est aussi écrit dans HDFS** :

```bash
hdfs dfs -cat /user/hadoop/datalake_demo/audit/runs/run_id=demo_qualite/_resume.json | head -40
```

**Les rejets, avec leur motif** (~5 s) :

```bash
spark-sql --master "local[2]" -e "SELECT event_id, source, reject_reason FROM parquet.\`/user/hadoop/datalake_demo/audit/rejects/run_id=demo_qualite\` ORDER BY reject_reason" 2>/dev/null
```

À dire : une ligne peut avoir plusieurs motifs (`INVALID_STATUS|NEGATIVE_VALUE`) ; `EVENT_BEFORE_DEPLOY` (47,6 % des lignes)
est une alerte et pas un rejet, sinon on perdait la moitié des données.

### 3:30–6:30 Logs enrichis, KPIs, incidents, DORA (Mathieu)

**Terminal 2** :

```bash
hdfs dfs -ls $ROOT/processed/logs_enriched | head -4
```

Puis dans beeline (les deux premières répondent en moins d'une seconde, sans job MapReduce ; la troisième en lance un
à cause du `ORDER BY`, ~16 s) :

```sql
-- KPIs des 6 equipes un jour de pic (le 7 : pic connu de payment-api)
SELECT team_name, nb_events, round(100 * error_rate, 2) AS error_pct,
       round(availability, 2) AS dispo, p95_rt
FROM dora.kpi_team_daily
WHERE event_month = '2026-02' AND event_date = DATE '2026-02-07';

-- incidents P1 de fevrier
SELECT incident_id, app_id, duration_h, round(error_rate, 3) AS error_rate, priority
FROM dora.incidents
WHERE event_month = '2026-02' AND priority = 'P1'
LIMIT 8;

-- metriques DORA par appli
SELECT app_id, nb_deployments, round(change_failure_rate, 2) AS cfr, round(mttr_hours, 1) AS mttr_h
FROM dora.dora_metrics
ORDER BY cfr DESC;
```

Résultats sur le jeu Docker : ~92 % de disponibilité pour une cible de 99 à 99,5 %, 149 incidents dont 34 P1
(Payments, Risk et Identity, les équipes qui ont une appli critique).

Les agrégats sur toute la période (q03, q04) lancent des jobs MapReduce de 35 s à près de 2 min :
montrer leurs résultats dans `docs/resultats.md` plutôt que de les lancer en direct.

### 6:30–8:30 Partition pruning et contrôle des partitions (Noah)

**Terminal 2, beeline** (instantané) :

```sql
EXPLAIN DEPENDENCY SELECT count(*) FROM dora.logs_enriched
WHERE event_date = '2026-01-15' AND app_id = 'payment-api';

EXPLAIN DEPENDENCY SELECT count(*) FROM dora.logs_enriched
WHERE app_id = 'payment-api';
```

À montrer : 1 partition dans `input_partitions` pour la première, 90 pour la seconde.

**Terminal 1** (~15 s) :

```bash
./scripts/check_hive_partitions.sh
```

À dire : compare `SHOW PARTITIONS` de Hive avec les dossiers HDFS pour chaque table ; sans `MSCK REPAIR` après un run,
Hive ne voit pas les nouveaux dossiers et renvoie 0 ligne.

### 8:30–10:00 HBase (Noah)

**Terminal 3, hbase shell** (réponses en moins d'une seconde) :

```ruby
get 'dora:incidents', 'INC-payment-api-2026020700'
get 'dora:app_status', 'payment-api'
scan 'dora:app_events', {STARTROW => 'payment-api#', STOPROW => 'payment-api$', LIMIT => 5, COLUMNS => ['e:event_ts', 'e:severity', 'e:status_code']}
```

À dire :
- RowKey de l'incident = `INC-<app>-<date heure>` : accès direct ;
- `app_events` : `app_id#reverse_ts#event_id`, le plus récent sort en premier au scan ;
- `hdfs_path` dans l'incident (`.../logs_enriched/event_date=2026-02-07`) : on retrouve le détail dans Hive en ne lisant qu'une partition.

## Après la démo

Supprimer le data lake de démonstration :

```bash
hdfs dfs -rm -r -skipTrash /user/hadoop/datalake_demo
```

## Si quelque chose plante

| Problème | Réaction |
|---|---|
| un service ne répond pas | `./scripts/00_check_env.sh` dit lequel ; montrer les captures de `docs/resultats.md` |
| Spark tué (mémoire) | relancer avec `SPARK_MASTER="local[2]" SPARK_DRIVER_MEMORY=900m` (ou `700m`) |
| Hive renvoie 0 ligne | partitions non déclarées : `beeline ... -f hive/99_repair_partitions.sql` |
| HBase vide | `./scripts/04_load_hbase.sh` (~1 min 45), sinon captures |
