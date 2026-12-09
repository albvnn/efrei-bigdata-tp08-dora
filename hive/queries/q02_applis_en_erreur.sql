-- q02 : applications les plus en erreur, sur les logs bruts
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" -f hive/queries/q02_applis_en_erreur.sql
--
-- ce qu'on cherche : quelles applis renvoient le plus d'erreurs serveur (5xx), en nombre et en taux,
-- puis d'ou viennent ces erreurs (code d'erreur, dependance appelee).
-- erreur serveur = status_code entre 500 et 599. Les 4xx sont des erreurs client, comptees a part.
--
-- attention : dans une table texte, un champ vide reste '' pour une colonne STRING (pas NULL),
-- d'ou le NULLIF(error_code, '') plus bas.
--
-- WHERE event_id <> 'event_id' : sinon la ligne d'en-tete de chaque csv est comptee comme un evenement (voir q01)
--
-- hive.auto.convert.join=false : dans le conteneur, la jointure convertie en map join (tache locale)
-- echoue (MapredLocalTask, return code 1). On force une jointure classique, cote reduce : un peu plus lent,
-- mais ref_applications ne fait que 12 lignes donc ca reste raisonnable.

SET hive.auto.convert.join=false;

USE dora;

-- 1. top des applications par nombre et taux de 5xx (nom via le referentiel)
SELECT l.app_id,
       a.app_name,
       a.criticality,
       count(*)                                                              AS nb_events,
       sum(CASE WHEN l.status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END)    AS nb_5xx,
       round(100 * avg(CASE WHEN l.status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END), 2) AS taux_5xx_pct,
       sum(CASE WHEN l.status_code BETWEEN 400 AND 499 THEN 1 ELSE 0 END)    AS nb_4xx,
       round(100 * avg(CASE WHEN l.status_code BETWEEN 400 AND 499 THEN 1 ELSE 0 END), 2) AS taux_4xx_pct
FROM dora.logs_raw l
JOIN dora.ref_applications a ON a.app_id = l.app_id
WHERE l.event_id <> 'event_id'
GROUP BY l.app_id, a.app_name, a.criticality
ORDER BY nb_5xx DESC;

-- resultat observe (jeu Docker, 90 jours) :
--   payment-api      | 6 247 5xx | 8,35 %   <- en tete, et c'est une appli critique
--   ticketing-api    | 6 222     | 8,30 %
--   risk-engine      | 6 084     | 8,05 %
--   ...
--   identity-portal  | 5 712     | 7,63 %   <- la moins en erreur
-- tous les taux sont entre 7,6 % et 8,4 % (8 % en moyenne) : sur 90 jours les ecarts entre applis sont faibles,
-- les vrais problemes sont des pics sur certains jours, qu'on retrouve avec la detection d'incidents (spark).
-- 4xx : environ 12 % pour chaque appli.

-- 2. repartition des 5xx par code d'erreur
SELECT coalesce(nullif(error_code, ''), '(sans code)')  AS error_code,
       count(*)                                         AS nb_5xx,
       round(100 * count(*) / sum(count(*)) OVER (), 2) AS part_pct
FROM dora.logs_raw
WHERE event_id <> 'event_id'
  AND status_code BETWEEN 500 AND 599
GROUP BY coalesce(nullif(error_code, ''), '(sans code)')
ORDER BY nb_5xx DESC;

-- resultat observe : 71 525 erreurs 5xx au total
--   (sans code)       35 647  49,8 %
--   TIMEOUT            9 013  12,6 %
--   DEPENDENCY_DOWN    9 003  12,6 %
--   HTTP_500           8 983  12,6 %
--   VALIDATION_ERROR   8 973  12,5 %
-- la moitie des 5xx n'a pas de code d'erreur, et les 4 codes sont aussi presents sur des 4xx
-- (HTTP_500 sur une reponse 4xx par exemple) : le code d'erreur est peu fiable dans ce jeu,
-- c'est une des alertes qualite du pipeline (ERROR_WITHOUT_CODE).

-- 3. repartition des 5xx par dependance appelee
SELECT l.dependency,
       count(*)                                                              AS nb_events,
       sum(CASE WHEN l.status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END)    AS nb_5xx,
       round(100 * avg(CASE WHEN l.status_code BETWEEN 500 AND 599 THEN 1 ELSE 0 END), 2) AS taux_5xx_pct
FROM dora.logs_raw l
WHERE l.event_id <> 'event_id'
GROUP BY l.dependency
ORDER BY nb_5xx DESC;

-- resultat observe : redis en tete (12 196 erreurs, 8,10 %), puis postgres, hdfs, partner_api, kafka et none,
-- tous entre 7,9 % et 8,1 % : aucune dependance ne ressort nettement sur la periode complete.

-- 4. detail pour l'appli la plus en erreur : code x dependance (a adapter avec un autre app_id)
SELECT coalesce(nullif(error_code, ''), '(sans code)') AS error_code,
       dependency,
       count(*)                                        AS nb_5xx
FROM dora.logs_raw
WHERE event_id <> 'event_id'
  AND app_id = 'payment-api'
  AND status_code BETWEEN 500 AND 599
GROUP BY coalesce(nullif(error_code, ''), '(sans code)'), dependency
ORDER BY nb_5xx DESC
LIMIT 10;

-- resultat observe : en tete les 5xx sans code (591 sur redis, 529 sur postgres...), puis DEPENDENCY_DOWN sur redis (160)
-- et HTTP_500 sur partner_api (155). Rien de vraiment concentre : il faut descendre au niveau de l'heure
-- (detection d'incidents spark) pour voir les pics de payment-api les 7 et 17 de chaque mois.
