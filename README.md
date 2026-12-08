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

Les données (`datalake/`) ne sont pas versionnées, elles sont fournies par l'enseignant.

Projet en cours, le README sera complété au fur et à mesure.
