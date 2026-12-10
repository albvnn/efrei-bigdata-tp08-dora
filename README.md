# Projet DORA - industrialisation

Projet Big Data EFREI (TP08). On construit une chaîne complète sur les logs applicatifs DORA :
HDFS pour le data lake, Spark pour les traitements, Hive pour l'analyse et HBase pour les accès rapides.

Groupe : Alban, Mathieu, Noah

## Organisation

- `conf/` : variables communes (chemins HDFS, url beeline...)
- `scripts/` : scripts de chargement et de lancement
- `spark/` : application Spark
- `hive/` : création des tables et requêtes
- `hbase/` : tables et requêtes HBase
- `docs/` : documentation et choix techniques

Les données (`datalake/`) ne sont pas versionnées (293 Mo), elles sont fournies par l'enseignant.
`scripts/get_datalake.sh` les récupère depuis son dépôt.

## Lancer sur Docker

Le conteneur `tp-hadoop` du TP01 doit tourner. Il n'a pas `git`, donc on récupère les données sur la machine hôte puis on copie tout le projet dans le conteneur :

```bash
./scripts/get_datalake.sh
docker cp . tp-hadoop:/home/hadoop/tp08
docker exec -u root tp-hadoop chown -R hadoop:hadoop /home/hadoop/tp08
docker exec -it --user hadoop tp-hadoop bash
```

Puis dans le conteneur :

```bash
cd ~/tp08
./scripts/00_check_env.sh
./scripts/01_load_hdfs.sh
./scripts/02_run_spark.sh
```

`02_run_spark.sh` passe ses arguments au pipeline, ex : `./scripts/02_run_spark.sh --start-date 2026-01-15 --end-date 2026-01-15`.
Le log de chaque run est dans `logs/spark_<run_id>.log`.

Pour tout relancer d'un coup (check, HDFS, Spark, Hive, HBase puis contrôle des partitions) :

```bash
./scripts/run_all.sh
./scripts/run_all.sh --start-date 2026-01-15 --end-date 2026-01-15
```

Il prend les mêmes arguments que `02_run_spark.sh`, s'arrête à la première étape en erreur et affiche la durée de chaque étape.
Avec `--skip-hbase-export` l'étape HBase est sautée. Log complet dans `logs/run_all_<run_id>.log`.

Sur le cluster, mêmes scripts : les variables de `conf/env.sh` se surchargent au lancement
(ex : `HDFS_USER=monlogin SPARK_MASTER=yarn ./scripts/run_all.sh`).

Projet en cours, le README sera complété au fur et à mesure.
