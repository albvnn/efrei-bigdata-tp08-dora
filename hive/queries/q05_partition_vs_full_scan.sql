-- q05 : meme question posee avec et sans les colonnes de partition, sur les logs bruts
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" -f hive/queries/q05_partition_vs_full_scan.sql
-- prerequis : hive/99_repair_partitions.sql deja passe (sinon 0 ligne et 0 partition)
--
-- ce qu'on cherche : montrer l'effet du partition pruning. dora.logs_raw est partitionnee par
-- year/month/day (un dossier HDFS par jour). Un filtre sur ces colonnes permet a Hive de ne lister
-- et lire qu'un seul dossier. Le meme filtre ecrit sur event_date (colonne normale du csv, pas une
-- partition) oblige Hive a ouvrir les 90 dossiers puis a jeter les lignes des autres jours.
-- les deux requetes renvoient exactement le meme resultat, seul le volume lu change.
--
-- WHERE event_id <> 'event_id' : ligne d'en-tete des csv comptee sinon (voir q01).
-- en B elle disparait de toute facon : 'event_date' n'est pas une DATE valide et devient NULL.
--
-- pour comparer les temps : lancer le fichier tel quel, beeline affiche la duree de chaque requete
-- ("N rows selected (x seconds)"). Les reporter dans les commentaires "resultat observe".

USE dora;

-- A. avec pruning : filtre sur les colonnes de partition -> 1 partition lue (1 fichier, ~3,4 Mo)
SELECT count(*)                                                            AS nb_events,
       sum(CASE WHEN status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END)    AS nb_5xx
FROM dora.logs_raw
WHERE year = '2026' AND month = '01' AND day = '15'
  AND event_id <> 'event_id';

-- resultat attendu : 10 000 evenements
-- resultat observe : a completer (nb_5xx, duree beeline)

-- B. sans pruning : meme jour, mais filtre sur event_date -> 90 partitions lues (90 fichiers, ~293 Mo)
SELECT count(*)                                                            AS nb_events,
       sum(CASE WHEN status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END)    AS nb_5xx
FROM dora.logs_raw
WHERE event_date = DATE '2026-01-15';

-- resultat attendu : les memes chiffres que A
-- resultat observe : a completer (duree beeline, attendue nettement plus longue que A)

-- preuve dans le plan : EXPLAIN DEPENDENCY liste les partitions en entree (input_partitions)
-- A : une seule entree, dora@logs_raw@year=2026/month=01/day=15
EXPLAIN DEPENDENCY
SELECT count(*) FROM dora.logs_raw
WHERE year = '2026' AND month = '01' AND day = '15';

-- B : les 90 partitions de la table, de year=2025/month=12/day=01 a year=2026/month=02/day=28
EXPLAIN DEPENDENCY
SELECT count(*) FROM dora.logs_raw
WHERE event_date = DATE '2026-01-15';

-- resultat observe : a completer (nombre d'elements dans input_partitions pour A et B)
--
-- conclusion : toujours filtrer sur year/month/day dans logs_raw. C'est pour ca qu'en zone processed,
-- logs_enriched est partitionnee directement par event_date (voir docs/partitionnement.md) :
-- la colonne qu'on filtre naturellement est aussi la colonne de partition.
--
-- la partie logs_enriched (pruning sur event_date, puis event_date + app_id, puis app_id seul)
-- sera ajoutee une fois la table processed creee (hive/04_processed_tables.sql).
