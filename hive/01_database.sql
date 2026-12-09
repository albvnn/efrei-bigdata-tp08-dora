-- base du projet, toutes les tables (raw, referentiels, processed, audit) sont dedans
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" --hivevar ROOT=$ROOT -f hive/01_database.sql

CREATE DATABASE IF NOT EXISTS dora
COMMENT 'Projet 08 DORA - logs applicatifs, referentiels, resultats et audit';
