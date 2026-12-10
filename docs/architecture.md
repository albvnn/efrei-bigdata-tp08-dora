# Architecture

Vue d'ensemble de la chaîne : d'où viennent les données, qui les transforme, où elles sont rangées et comment on les relit.
Le détail de chaque partie est dans les autres documents de `docs/` (liens en fin de page).

## 1. Schéma des flux

```text
 projet (datalake/ recupere par get_datalake.sh + tests/quality_samples/)
        |
        | 01_load_hdfs.sh (hdfs dfs -put)
        v
 HDFS /user/<id>/datalake
   raw/application_logs/year=/month=/day=/    csv fourni, jamais modifie
   raw/quality_samples/                       lignes de test qualite
   reference/<6 referentiels>/                csv
        |
        | 02_run_spark.sh -> spark/dora_pipeline.py
        v
 Spark : lecture -> qualite -> enrichissement -> KPIs -> incidents -> DORA -> export HBase
        |                                                   |
        v                                                   v
 processed/ (parquet)                                 audit/
   logs_enriched/event_date=                            rejects/run_id=   lignes rejetees + motif
   kpi_app_daily/event_month=                           runs/run_id=      resume d'execution
   kpi_team_daily/event_month=                          hive_checks/      controle des partitions
   incidents/event_month=
   dora_metrics/  dora_deployments/
   hbase_export/<table>/ (tsv)
        |                         |                          |
        | 03_create_hive.sh       | 04_load_hbase.sh         | 03_create_hive.sh
        v                         v                          v
 Hive : tables externes      HBase : 5 tables           Hive : audit_rejects, audit_runs
 (SQL, analyse)              (get / scan par cle)
```

`scripts/run_all.sh` enchaîne tout dans l'ordre : `00_check_env.sh`, `01_load_hdfs.sh`, `02_run_spark.sh`,
`03_create_hive.sh`, `04_load_hbase.sh`, puis `check_hive_partitions.sh`. Il s'arrête à la première étape en erreur.

## 2. Rôle de chaque zone HDFS

| Zone | Contenu | Écrit par | Règle |
|---|---|---|---|
| `raw` | logs bruts fournis, un CSV par jour, et les lignes de test qualité à part | `01_load_hdfs.sh` | **jamais modifiée** : en cas d'erreur on corrige le code et on relance, la donnée d'origine reste disponible |
| `reference` | les 6 référentiels (applications, équipes, budgets, services, SLA, déploiements) | `01_load_hdfs.sh` | recopiée à chaque chargement, petits fichiers |
| `processed` | résultats en Parquet : logs enrichis, KPIs, incidents, métriques DORA, et les TSV pour HBase | Spark | recalculable à tout moment depuis `raw` et `reference` |
| `audit` | rejets, résumé de chaque run, rapports de contrôle des partitions | Spark et `check_hive_partitions.sh` | un dossier par run, on garde l'historique |

Les choix de partitionnement de chaque zone sont expliqués dans `docs/partitionnement.md`.

## 3. Rôle de chaque composant

**HDFS : le stockage.** Toutes les données du projet y sont, y compris celles de HBase (`hbase.rootdir` est dans HDFS).
Les autres composants ne font que lire et écrire dans HDFS.

**Spark : les traitements.** Un seul job (`spark/dora_pipeline.py`) découpé en modules dans `spark/dora/` :

| Module | Rôle |
|---|---|
| `config.py` | chemins HDFS de toutes les entrées et sorties, à partir de `--root` |
| `schemas.py` | schémas explicites des CSV (pas d'`inferSchema`) |
| `session.py` | réglages de la SparkSession (partitions de shuffle, AQE, overwrite dynamique, UTC) |
| `io.py` | lecture des logs et des référentiels, filtre sur la période demandée |
| `quality.py` | règles de rejet et d'alerte, écriture des rejets |
| `enrich.py` | jointures avec les 6 référentiels et colonnes calculées |
| `kpis.py` | KPIs par application et par équipe, par jour |
| `incidents.py` | détection des incidents par rapport à la baseline de chaque appli |
| `dora_metrics.py` | fréquence de déploiement, taux d'échec des changements, MTTR, impact de chaque déploiement |
| `hbase_export.py` | préparation des TSV `(rowkey, colonnes)` pour les 5 tables HBase |
| `audit.py` | résumé d'exécution (compteurs, sorties, statut), écrit même si le run échoue |

**Hive : l'analyse en SQL.** Des tables **externes** posées sur les dossiers HDFS, sans copie : `logs_raw` et les
référentiels sur `raw` et `reference`, les tables de résultats sur `processed`, `audit_rejects` et `audit_runs` sur `audit`.
Un `DROP TABLE` ne supprime que la définition, les fichiers restent. Les nouvelles partitions écrites par Spark sont déclarées
par `MSCK REPAIR TABLE` (`hive/99_repair_partitions.sql`). Les requêtes d'analyse sont dans `hive/queries/`.

**HBase : les accès rapides par clé.** 5 tables dans le namespace `dora`, alimentées par `ImportTsv` à partir des TSV de Spark.
HBase ne sert qu'aux questions ciblées : un incident par son identifiant, le dernier statut d'une appli,
les événements récents d'une appli, une requête par son `request_id`, les dépassements de SLA des dernières heures.
Les agrégats et les analyses restent dans Hive. Modèle et RowKeys : `docs/hbase_modele.md`.

**YARN et MapReduce.** Dans le conteneur, Hive exécute ses requêtes en MapReduce (`hive.execution.engine=mr`) et
`ImportTsv` est aussi un job MapReduce : les deux ont besoin de YARN. Spark tourne en `local[*]` par défaut dans Docker
et sur YARN sur le cluster.

**Metastore Hive.** Les définitions des tables et la liste des partitions sont dans une base PostgreSQL du conteneur,
pas dans HDFS. C'est pour ça qu'un dossier ajouté dans HDFS n'est pas vu par Hive tant que `MSCK REPAIR` n'a pas tourné.

## 4. Docker et cluster

Le code est le même dans les deux cas. Tout ce qui change passe par les variables de `conf/env.sh`,
qu'on peut surcharger au lancement sans modifier de fichier :

| Variable | Docker (défaut) | Cluster |
|---|---|---|
| `HDFS_USER` | `hadoop` (`whoami`) | le compte étudiant |
| `ROOT` | `/user/hadoop/datalake` | `/user/<compte>/datalake` |
| `SPARK_MASTER` | `local[*]` | `yarn` |
| `BEELINE_URL` | `jdbc:hive2://localhost:10000/default;auth=noSasl` | l'URL HiveServer2 du cluster |
| `SPARK_DRIVER_MEMORY` | `2g` | `2g` suffit |
| `SHUFFLE_PARTITIONS` | `24` | à augmenter selon le nombre d'exécuteurs (ex. 48) |

Exemple sur le cluster :

```bash
HDFS_USER=monlogin SPARK_MASTER=yarn BEELINE_URL="jdbc:hive2://<serveur>:10000/default" ./scripts/run_all.sh
```

Autres différences :

- **Code Python** : en `local[*]` tout tourne dans le driver ; sur YARN, le package `dora` est envoyé aux exécuteurs
  dans un zip (`--py-files dora.zip`, fait par `02_run_spark.sh`). Le zip est construit avec `python3 -m zipfile`
  car `zip` n'est pas installé dans le conteneur.
- **Récupération des données** : le conteneur n'a pas `git`. `get_datalake.sh` tourne sur la machine hôte,
  puis on copie le projet dans le conteneur avec `docker cp` (commandes dans le README).
- **Persistance** : dans Docker, les données HDFS sont dans le volume `tp_hadoop_data` (monté sur `/data`) et le metastore Hive
  dans `tp_postgres_data`. Arrêter et relancer le conteneur ne perd rien ; supprimer les volumes efface tout.
- **Mémoire** : dans le conteneur, HDFS, YARN, Hive, HBase et Spark partagent la même mémoire. Le run complet passe avec
  les valeurs par défaut, mais si le driver Spark est tué, on peut réduire avec `SPARK_MASTER="local[2]" SPARK_DRIVER_MEMORY=900m`
  (voir `docs/resultats.md`).
- **Volume** : Docker a 10 000 événements par jour sur 90 jours ; le cluster doit en avoir au moins 50 000 par jour sur 30 jours.
  Un fichier par jour reste bien en dessous d'un bloc HDFS de 128 Mo, le partitionnement ne change pas.

## 5. Limites du projet

- **Batch uniquement.** Tout est recalculé à chaque run, il n'y a pas de traitement en continu. HBase n'est à jour
  qu'après un run complet.
- **Données synthétiques.** Environ 8 % de 5xx tous les jours pour toutes les applis : aucune appli n'atteint sa cible de
  disponibilité (99 % ou 99,5 %), et les écarts entre applis sont faibles. Les conclusions servent à montrer la méthode,
  pas à juger de vraies équipes.
- **Déploiements incohérents avec les logs.** Les 48 déploiements sont datés entre le 05/01 et le 20/01/2026, alors que
  47,6 % des logs citent un déploiement qui n'a pas encore eu lieu. On le compte en alerte (`EVENT_BEFORE_DEPLOY`)
  sans rejeter les lignes (`docs/qualite_audit.md`).
- **Lead time absent.** C'est la quatrième métrique DORA (temps entre le commit et la mise en production) : les données
  ne contiennent pas de date de commit, on ne peut pas la calculer. Les trois autres sont calculées.
- **Seuils d'incidents choisis à la main.** 3 écarts-types par heure, 2 par jour, avec une baseline sur toute la période :
  d'autres seuils donneraient d'autres incidents.
- **Relance d'une partie de la période.** Les logs enrichis sont partitionnés par jour et seuls les jours relancés sont
  réécrits. Les KPIs et incidents sont partitionnés par mois : relancer un seul jour réécrit le mois entier avec ce seul jour.
  Pour rester cohérent, relancer des mois complets ou toute la période.
- **Pas de purge de l'audit.** `audit/rejects` et `audit/runs` gardent tous les runs, à nettoyer à la main.
- **Pas d'ordonnanceur.** `run_all.sh` se lance à la main ; en production il faudrait un cron, Oozie ou Airflow,
  et une alerte quand un run finit en `FAILED`.
- **Limites HBase** (pas d'index secondaire, hotspot possible, pas de TTL) : détaillées dans `docs/hbase_modele.md`.

## 6. Pour aller plus loin

| Document | Contenu |
|---|---|
| `docs/schemas.md` | colonnes et types de chaque jeu, schémas de sortie |
| `docs/partitionnement.md` | partitionnement, Parquet, nombre de fichiers |
| `docs/qualite_audit.md` | règles de qualité, rejets, résumé d'exécution |
| `docs/hbase_modele.md` | tables HBase, RowKeys, alimentation |
| `docs/resultats.md` | chiffres d'un run complet |
