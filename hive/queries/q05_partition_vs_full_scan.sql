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
-- resultat observe : 10 000 evenements, 772 en 5xx, ~16 s

-- B. sans pruning : meme jour, mais filtre sur event_date -> 90 partitions lues (90 fichiers, ~293 Mo)
SELECT count(*)                                                            AS nb_events,
       sum(CASE WHEN status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END)    AS nb_5xx
FROM dora.logs_raw
WHERE event_date = DATE '2026-01-15';

-- resultat attendu : les memes chiffres que A
-- resultat observe : memes chiffres en ~18 s, a peine plus que A. Sur 293 Mo, c'est le lancement du job mr
-- qui prend presque tout le temps : l'ecart se verrait sur un vrai volume (cluster).

-- preuve dans le plan : EXPLAIN DEPENDENCY liste les partitions en entree (input_partitions)
-- A : une seule entree, dora@logs_raw@year=2026/month=01/day=15
EXPLAIN DEPENDENCY
SELECT count(*) FROM dora.logs_raw
WHERE year = '2026' AND month = '01' AND day = '15';

-- B : les 90 partitions de la table, de year=2025/month=12/day=01 a year=2026/month=02/day=28
EXPLAIN DEPENDENCY
SELECT count(*) FROM dora.logs_raw
WHERE event_date = DATE '2026-01-15';

-- resultat observe : 1 element dans input_partitions pour A (year=2026/month=01/day=15), 90 pour B
--
-- conclusion : toujours filtrer sur year/month/day dans logs_raw. C'est pour ca qu'en zone processed,
-- logs_enriched est partitionnee directement par event_date (voir docs/partitionnement.md) :
-- la colonne qu'on filtre naturellement est aussi la colonne de partition.

-- ===== meme exercice sur logs_enriched (Parquet, partitionnee par event_date) =====
-- spark ecrit un fichier par jour, trie par app_id puis event_ts (sortWithinPartitions)

-- C. filtre sur la partition seule -> 1 partition lue
SELECT count(*)                                              AS nb_events,
       sum(CASE WHEN is_server_error THEN 1 ELSE 0 END)      AS nb_5xx
FROM dora.logs_enriched
WHERE event_date = '2026-01-15';

-- resultat observe : 10 000 evenements, 772 en 5xx, 13 s

-- D. partition + app_id -> toujours 1 partition, et dans le fichier Parquet seules les lignes
-- de payment-api sont gardees. Les fichiers sont tries par app_id, donc les stats min/max de chaque
-- row group permettent en theorie de sauter les autres applis. Ici un fichier fait ~1 Mo,
-- donc un seul row group : le gain vient surtout de la partition.
SELECT count(*)                                              AS nb_events,
       sum(CASE WHEN is_server_error THEN 1 ELSE 0 END)      AS nb_5xx
FROM dora.logs_enriched
WHERE event_date = '2026-01-15' AND app_id = 'payment-api';

-- resultat observe : 835 evenements, 58 en 5xx, 17 s

-- E. app_id seul -> app_id n'est pas une partition, Hive lit les 90 partitions
SELECT count(*)                                              AS nb_events,
       sum(CASE WHEN is_server_error THEN 1 ELSE 0 END)      AS nb_5xx
FROM dora.logs_enriched
WHERE app_id = 'payment-api';

-- resultat observe : 74 785 evenements, 6 247 en 5xx (meme total que q02 sur les logs bruts), 18 s

-- preuve dans le plan, comme pour A et B
EXPLAIN DEPENDENCY
SELECT count(*) FROM dora.logs_enriched
WHERE event_date = '2026-01-15' AND app_id = 'payment-api';

EXPLAIN DEPENDENCY
SELECT count(*) FROM dora.logs_enriched
WHERE app_id = 'payment-api';

-- resultat observe : 1 partition pour la premiere (event_date=2026-01-15), 90 pour la seconde
-- les durees C, D, E sont proches (13 a 18 s) : avec 89 Mo au total, c'est le lancement du job mr
-- qui prend presque tout le temps. Parquet aide aussi E : seules les colonnes app_id et is_server_error
-- sont lues dans les 90 fichiers. La difference se verrait sur un vrai volume, ou sur le cluster.
--
-- conclusion logs_enriched : filtrer d'abord sur event_date. Pour une question sur une appli
-- sur toute la periode, passer par kpi_app_daily (1 080 lignes) plutot que par les logs.
