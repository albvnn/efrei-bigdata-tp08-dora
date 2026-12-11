# Projet DORA - industrialisation

Projet Big Data EFREI (TP08). Chaîne complète sur les logs applicatifs DORA (900 000 événements, 12 applications, 6 équipes) :
HDFS pour le data lake, Spark pour les contrôles et les calculs, Hive pour l'analyse en SQL et HBase pour les accès rapides par clé.
Tout se relance avec une seule commande, `scripts/run_all.sh`, sur Docker comme sur le cluster.

## Groupe

| Membre | Partie |
|---|---|
| Alban | ingestion HDFS, schémas, lecture, règles de qualité, audit, `run_all.sh`, README |
| Mathieu | partitionnement et écriture Parquet, KPIs, incidents, métriques DORA, scripts et tables Hive, résultats et analyse |
| Noah | session Spark et réglages, jointures avec les référentiels, tables Hive brutes et référentiels, contrôle des partitions, requêtes de démo, modèle et chargement HBase, slides |

## Prérequis

**Docker** : le conteneur `tp-hadoop` du TP01 démarré et `healthy` (`docker ps`).
Il contient Hadoop 3.3.6 (HDFS + YARN), Spark 3.5.8, Hive 4.0.1, HBase 2.5.15 et Python 3.10.
Sur la machine hôte il faut `git` pour récupérer les données (le conteneur ne l'a pas).

**Cluster** : un compte avec un espace `/user/<compte>` dans HDFS, et l'accès à YARN, HiveServer2 et HBase.

Les données (`datalake/`, 293 Mo) ne sont pas versionnées : `scripts/get_datalake.sh` les récupère dans le dépôt de l'enseignant.

## Lancer sur Docker (3 commandes)

Depuis la racine du projet, sur la machine hôte :

```bash
./scripts/get_datalake.sh
docker cp . tp-hadoop:/home/hadoop/tp08 && docker exec -u root tp-hadoop chown -R hadoop:hadoop /home/hadoop/tp08
docker exec -u hadoop tp-hadoop bash -lc 'cd ~/tp08 && ./scripts/run_all.sh'
```

`run_all.sh` enchaîne :

| Étape | Script | Durée observée |
|---|---|---:|
| vérification des services | `scripts/00_check_env.sh` | ~8 s |
| chargement de `raw` et `reference` dans HDFS | `scripts/01_load_hdfs.sh` | ~6 s (rien n'est recopié si c'est déjà chargé) |
| pipeline Spark | `scripts/02_run_spark.sh` | ~1 min |
| base et tables Hive, réparation des partitions | `scripts/03_create_hive.sh` | ~8 s |
| tables et chargement HBase | `scripts/04_load_hbase.sh` | ~1 min 45 |
| contrôle partitions Hive / HDFS | `scripts/check_hive_partitions.sh` | ~15 s |

Environ 3 minutes 30 au total. Il s'arrête à la première étape en erreur et dit laquelle.
Logs : `logs/run_all_<run_id>.log` et `logs/spark_<run_id>.log`.

Pour travailler dans le conteneur : `docker exec -it -u hadoop tp-hadoop bash`, puis `cd ~/tp08`.

Si le driver Spark est tué faute de mémoire (tous les services partagent la mémoire du conteneur) :
`SPARK_MASTER="local[2]" SPARK_DRIVER_MEMORY=900m ./scripts/run_all.sh`, et `700m` si ça ne suffit toujours pas.
Avec 8 Go pour Docker et aucun autre conteneur lancé, les réglages par défaut passent (run complet en ~3 min).

## Lancer sur le cluster (3 commandes)

```bash
git clone https://github.com/albvnn/efrei-bigdata-tp08-dora.git && cd efrei-bigdata-tp08-dora
./scripts/get_datalake.sh
HDFS_USER=<compte> SPARK_MASTER=yarn BEELINE_URL="jdbc:hive2://<serveur>:10000/default" ./scripts/run_all.sh
```

Le code ne change pas, seules les variables de `conf/env.sh` sont surchargées au lancement.
Si le jeu du cluster est fourni ailleurs, le déposer dans `datalake/` (ou passer `LOCAL_DATALAKE=<dossier>`) à la place de la 2e commande.
Détail des différences Docker / cluster : `docs/architecture.md`.

## Options du pipeline

`run_all.sh` et `02_run_spark.sh` passent leurs arguments à `spark/dora_pipeline.py` :

| Option | Effet |
|---|---|
| `--start-date AAAA-MM-JJ`, `--end-date AAAA-MM-JJ` | ne traite que cette période (seules les partitions concernées sont lues et réécrites) |
| `--run-id <id>` | identifiant du run, par défaut date et heure du lancement |
| `--with-quality-samples` | ajoute les 24 lignes invalides de `tests/quality_samples/` pour tester les règles de qualité |
| `--skip-hbase-export` | ne prépare pas les fichiers HBase (`run_all.sh` saute alors l'étape HBase) |

Exemple : `./scripts/run_all.sh --start-date 2026-01-01 --end-date 2026-01-31`.
Les KPIs et incidents sont rangés par mois : relancer des mois complets (voir les limites dans `docs/architecture.md`).

## Scripts de création de la base

Tous les scripts sont relançables (`IF NOT EXISTS`, aucun `DROP`). Avant de les lancer à la main dans le conteneur :

```bash
cd ~/tp08 && source conf/env.sh
```

**Hive** : `scripts/03_create_hive.sh` lance les fichiers `hive/NN_*.sql` dans l'ordre. Pour un seul fichier :

```bash
beeline -u "$BEELINE_URL" -n "$HDFS_USER" --hivevar ROOT="$ROOT" -f hive/01_database.sql
```

| Fichier | Contenu |
|---|---|
| `hive/01_database.sql` | base `dora` |
| `hive/02_raw_tables.sql` | `dora.logs_raw`, table externe sur `raw/application_logs`, partitions `year/month/day` |
| `hive/03_reference_tables.sql` | les 6 référentiels `dora.ref_*` sur `reference/` |
| `hive/04_processed_tables.sql` | `logs_enriched`, `kpi_app_daily`, `kpi_team_daily`, `incidents`, `dora_metrics`, `dora_deployments` (Parquet) |
| `hive/05_audit_tables.sql` | `audit_rejects` et `audit_runs` sur `audit/` |
| `hive/99_repair_partitions.sql` | `MSCK REPAIR TABLE` sur toutes les tables partitionnées, à relancer après chaque run Spark |

Le `--hivevar ROOT` remplace `${hivevar:ROOT}` dans les `LOCATION` : les tables pointent sur le data lake de l'utilisateur.

**HBase** : namespace `dora` et 5 tables (`incidents`, `app_status`, `app_events`, `requests`, `sla_recent`).

```bash
hbase shell -n hbase/01_create_tables.hbase
```

Le chargement des données se fait ensuite avec `scripts/04_load_hbase.sh` (`ImportTsv` à partir des exports Spark).

## Requêtes de démonstration

| Fichier | Question |
|---|---|
| `hive/queries/q01_volume_par_jour.sql` | volume par jour et par mois, jours incomplets |
| `hive/queries/q02_applis_en_erreur.sql` | applications les plus en erreur, par code d'erreur et dépendance |
| `hive/queries/q03_depassements_sla.sql` | dépassements de SLA par appli et par mois, p95 comparé au SLA |
| `hive/queries/q04_indicateurs_equipe.sql` | indicateurs par équipe : erreurs, disponibilité, incidents, coût par incident |
| `hive/queries/q05_partition_vs_full_scan.sql` | même requête avec et sans filtre sur la partition (`EXPLAIN DEPENDENCY`) |
| `hbase/02_demo_queries.hbase` | un `get` ou `scan` par cas d'accès HBase |

```bash
beeline -u "$BEELINE_URL" -n "$HDFS_USER" -f hive/queries/q03_depassements_sla.sql
hbase shell -n hbase/02_demo_queries.hbase
```

## Livrables

| Livrable demandé | Où |
|---|---|
| Code | `spark/` (application Spark), `hive/` (tables et requêtes), `hbase/` (tables et requêtes), `scripts/` |
| Documentation | `docs/architecture.md` (flux, composants, Docker / cluster, limites), `docs/partitionnement.md`, `docs/schemas.md`, `docs/hbase_modele.md` |
| Résultats | `docs/resultats.md` : chemins HDFS, tables Hive, résultats des requêtes, exemples HBase |
| Qualité | `docs/qualite_audit.md` : règles, rejets, résumé d'exécution ; jeu de test dans `tests/quality_samples/` |
| Analyse | `docs/analyse.md` : indicateurs observés et interprétation |
| Présentation | `docs/demo.md` (déroulé de la démo de 10 minutes), slides dans `presentation/` |

## Organisation du dépôt

```text
conf/env.sh            variables communes (ROOT, SPARK_MASTER, BEELINE_URL...)
scripts/               chargement HDFS, lancement Spark, Hive, HBase, run_all.sh
spark/dora_pipeline.py point d'entrée du job Spark
spark/dora/            modules : lecture, qualité, enrichissement, KPIs, incidents, DORA, export HBase, audit
hive/                  création des tables (01 à 05, 99) et requêtes (queries/)
hbase/                 création des tables et requêtes de démo
tests/quality_samples/ lignes invalides pour tester les règles de qualité
docs/                  documentation
```

Données produites dans HDFS, sous `/user/<compte>/datalake` :

```text
raw/            logs bruts et référentiels fournis, jamais modifiés
reference/
processed/      résultats Spark en Parquet (+ TSV pour HBase)
audit/          rejets, résumé de chaque run, contrôles de partitions
```
