-- synchronise les partitions des tables externes avec les dossiers presents dans HDFS
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" --hivevar ROOT=$ROOT -f hive/99_repair_partitions.sql
-- lance en dernier par scripts/03_create_hive.sh, a relancer apres chaque nouveau chargement ou run spark
--
-- pourquoi : creer une table partitionnee ne declare aucune partition dans le metastore.
-- sans MSCK, SELECT count(*) FROM dora.logs_raw renvoie 0 alors que les 90 dossiers sont bien dans HDFS.
-- MSCK REPAIR parcourt LOCATION, trouve les dossiers year=/month=/day= et ajoute les partitions manquantes.
-- SYNC PARTITIONS : ajoute les nouvelles partitions ET retire celles dont le dossier n'existe plus
-- (sinon une partition supprimee dans HDFS reste declaree et fait echouer les requetes).
--
-- chaque nouvelle table partitionnee doit etre ajoutee ici (processed, audit)

USE dora;

-- logs bruts : un dossier par jour (year=YYYY/month=MM/day=DD)
MSCK REPAIR TABLE dora.logs_raw SYNC PARTITIONS;

-- verification : 90 partitions sur le jeu Docker, de year=2025/month=12/day=01 a year=2026/month=02/day=28
SHOW PARTITIONS dora.logs_raw;

-- zone processed : un dossier par jour pour les logs enrichis (90), un par mois pour kpis et incidents (3)
MSCK REPAIR TABLE dora.logs_enriched SYNC PARTITIONS;
MSCK REPAIR TABLE dora.kpi_app_daily SYNC PARTITIONS;
MSCK REPAIR TABLE dora.kpi_team_daily SYNC PARTITIONS;
MSCK REPAIR TABLE dora.incidents SYNC PARTITIONS;

SHOW PARTITIONS dora.incidents;

-- zone audit : un dossier par run (run_id=...), une partition de plus a chaque execution du pipeline
MSCK REPAIR TABLE dora.audit_rejects SYNC PARTITIONS;
MSCK REPAIR TABLE dora.audit_runs SYNC PARTITIONS;

SHOW PARTITIONS dora.audit_runs;
