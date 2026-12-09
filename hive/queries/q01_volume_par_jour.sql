-- q01 : volume d'evenements par jour et par mois, sur les logs bruts
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" -f hive/queries/q01_volume_par_jour.sql
-- prerequis : hive/99_repair_partitions.sql deja passe (sinon 0 ligne)
--
-- ce qu'on cherche : verifier que chaque jour est complet apres le chargement HDFS,
-- reperer un jour manquant ou un fichier tronque avant de lancer les traitements.
-- on groupe sur les colonnes de partition : Hive n'a besoin que du nombre de lignes de chaque dossier.
--
-- piege rencontre : avec le moteur mr du conteneur, l'input format par defaut (CombineHiveInputFormat)
-- ignore skip.header.line.count. La ligne d'en-tete de chaque csv est comptee : 10 001 lignes par jour
-- au lieu de 10 000 (et 13 applis au lieu de 12 dans ref_applications). Un SELECT * ... LIMIT n'est pas
-- concerne (pas de job), seules les requetes qui lancent un job le sont.
-- SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat corrige le probleme mais lance
-- un mapper par fichier : 8 min au lieu de 1 min 40 pour ce fichier. On filtre donc l'en-tete a la main :
-- WHERE event_id <> 'event_id'

USE dora;

-- 1. nombre d'evenements par jour
SELECT year, month, day, count(*) AS nb_events
FROM dora.logs_raw
WHERE event_id <> 'event_id'   -- ligne d'en-tete des csv
GROUP BY year, month, day
ORDER BY year, month, day;

-- resultat observe (jeu Docker) : 90 lignes, du 2025-12-01 au 2026-02-28,
-- exactement 10 000 evenements chaque jour (pas de jour manquant ni incomplet)

-- 2. total par mois, avec le nombre de jours et la moyenne par jour
SELECT year, month,
       count(DISTINCT day)                         AS nb_jours,
       count(*)                                    AS nb_events,
       round(count(*) / count(DISTINCT day), 0)    AS moy_par_jour
FROM dora.logs_raw
WHERE event_id <> 'event_id'   -- ligne d'en-tete des csv
GROUP BY year, month
ORDER BY year, month;

-- resultat observe (jeu Docker) :
--   2025 | 12 | 31 | 310 000 | 10 000
--   2026 | 01 | 31 | 310 000 | 10 000
--   2026 | 02 | 28 | 280 000 | 10 000
-- total 900 000, conforme au volume annonce dans le sujet

-- 3. controle rapide : jours dont le volume s'ecarte de la moyenne (aucun attendu ici)
SELECT year, month, day, nb_events
FROM (
    SELECT year, month, day, count(*) AS nb_events
    FROM dora.logs_raw
    WHERE event_id <> 'event_id'
    GROUP BY year, month, day
) j
WHERE nb_events < 0.9 * 10000 OR nb_events > 1.1 * 10000;

-- resultat observe : 0 ligne
