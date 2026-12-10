-- q04 : indicateurs par equipe, sur la zone processed
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" -f hive/queries/q04_indicateurs_equipe.sql
-- prerequis : un run spark complet puis hive/99_repair_partitions.sql
--
-- ce qu'on cherche : comparer les 6 equipes sur toute la periode : taux d'erreur, temps de reponse,
-- disponibilite par rapport a la cible du contrat, incidents, et ce que coute un incident.
-- tout vient des tables deja agregees par spark (kpi_team_daily, kpi_app_daily, incidents) :
-- pas besoin de relire les 900 000 logs.
--
-- cout de la periode = somme de run_budget_daily (run_budget annuel / 365) sur les jours de la periode
-- cout par incident = cout de la periode / nombre d'incidents. C'est un ordre de grandeur pour comparer
-- les equipes, pas un vrai cout : le budget run paie aussi tout ce qui marche bien.
--
-- hive.auto.convert.join=false : meme probleme de map join que dans q02 (MapredLocalTask, return code 1)

SET hive.auto.convert.join=false;

USE dora;

-- 1. tableau de bord par equipe
WITH equipe AS (
    SELECT team_id,
           max(team_name)                                       AS team_name,
           count(*)                                             AS nb_jours,
           sum(nb_events)                                       AS nb_events,
           sum(nb_5xx) / sum(nb_events)                         AS error_rate,
           sum(nb_sla_breach) / sum(nb_events)                  AS sla_breach_rate,
           avg(p95_rt)                                          AS p95_moyen,
           sum(run_budget_daily)                                AS cout_periode
    FROM dora.kpi_team_daily
    GROUP BY team_id
),
dispo AS (
    -- la cible est par appli : on compte les jours x applis au-dessus de la cible
    SELECT team_id,
           avg(availability)                                    AS dispo_moyenne,
           max(availability_target)                             AS cible_max,
           sum(CASE WHEN availability_ok THEN 1 ELSE 0 END)     AS nb_jours_ok,
           count(*)                                             AS nb_jours_appli
    FROM dora.kpi_app_daily
    GROUP BY team_id
),
inc AS (
    SELECT team_id,
           count(*)                                             AS nb_incidents,
           sum(CASE WHEN priority = 'P1' THEN 1 ELSE 0 END)     AS nb_p1,
           sum(duration_h)                                      AS heures_incident
    FROM dora.incidents
    GROUP BY team_id
)
SELECT e.team_id,
       e.team_name,
       e.nb_events,
       round(100 * e.error_rate, 2)                             AS error_pct,
       round(100 * e.sla_breach_rate, 2)                        AS sla_breach_pct,
       round(e.p95_moyen, 0)                                    AS p95_moyen_ms,
       round(d.dispo_moyenne, 2)                                AS dispo_pct,
       d.cible_max                                              AS cible_pct,
       concat(d.nb_jours_ok, '/', d.nb_jours_appli)             AS jours_ok,
       coalesce(i.nb_incidents, 0)                              AS nb_incidents,
       coalesce(i.nb_p1, 0)                                     AS nb_p1,
       coalesce(i.heures_incident, 0)                           AS heures_incident,
       round(e.cout_periode, 0)                                 AS cout_periode,
       round(e.cout_periode / i.nb_incidents, 0)                AS cout_par_incident
FROM equipe e
JOIN dispo d ON d.team_id = e.team_id
LEFT JOIN inc i ON i.team_id = e.team_id
ORDER BY nb_incidents DESC;

-- resultat observe (90 jours) :
--   equipe         | 5xx    | sla    | p95     | dispo  | cible | jours ok | incidents | P1 | heures | cout periode | cout/incident
--   Mobile         | 7,83 % | 29,6 % | 2061 ms | 92,17 % | 99,0 | 0/180 | 29 |  0 | 190 |  73 973 | 2 551
--   Payments       | 8,20 % | 29,7 % | 1098 ms | 91,80 % | 99,5 | 0/180 | 28 | 14 | 327 | 103 562 | 3 699
--   Data Platform  | 7,91 % | 29,9 % | 2048 ms | 92,09 % | 99,0 | 0/180 | 28 |  0 |  78 | 150 411 | 5 372
--   Risk           | 8,02 % | 29,8 % | 1080 ms | 91,98 % | 99,5 | 0/180 | 24 | 13 |  93 | 128 219 | 5 342
--   Identity       | 7,76 % | 29,5 % | 1338 ms | 92,24 % | 99,5 | 0/180 | 23 |  7 | 161 |  88 767 | 3 859
--   Support        | 8,03 % | 29,7 % | 3575 ms | 91,97 % | 99,0 | 0/180 | 17 |  0 | 113 |  44 384 | 2 611
-- Payments est l'equipe a surveiller : taux de 5xx le plus haut, 14 incidents P1 (payment-api est critique)
-- et 327 heures en incident. Data Platform et Risk ont le cout par incident le plus eleve (gros budget run).
-- le p95 depend surtout du SLA des applis de l'equipe (Support a crm-sync a 1 500 ms), pas de la qualite.

-- 2. disponibilite contre la cible, par application
SELECT k.app_id,
       k.team_id,
       round(avg(k.availability), 2)                            AS dispo_moyenne,
       max(k.availability_target)                               AS cible,
       round(min(k.availability), 2)                            AS pire_jour,
       sum(CASE WHEN k.availability_ok THEN 1 ELSE 0 END)       AS nb_jours_ok,
       count(*)                                                 AS nb_jours
FROM dora.kpi_app_daily k
GROUP BY k.app_id, k.team_id
ORDER BY dispo_moyenne;

-- resultat observe : aucune appli n'atteint sa cible, aucun jour (0/90 partout).
-- dispo moyenne entre 91,6 % (payment-api) et 92,4 % (identity-portal), pire jour 89,3 % (payment-api).
-- avec ~8 % de 5xx tous les jours, la disponibilite calculee (100 x (1 - error_rate)) ne peut pas
-- approcher 99 % : le jeu de donnees contient beaucoup plus d'erreurs qu'une vraie prod.

-- 3. incidents par equipe, priorite et type de detection
SELECT team_id,
       priority,
       detection,
       count(*)                       AS nb_incidents,
       round(avg(duration_h), 1)      AS duree_moy_h,
       round(100 * avg(error_rate), 1) AS error_pct_moyen
FROM dora.incidents
GROUP BY team_id, priority, detection
ORDER BY team_id, priority, detection;

-- resultat observe : 149 incidents, 20 lignes. Les P1 sont seulement chez Payments (14), Risk (13)
-- et Identity (7), les equipes qui ont une appli critique. Data Platform et Support n'ont que des P2/P3.
-- les incidents "heure" durent 1 h avec ~25 % de 5xx, les incidents "jour" durent 24 h avec ~10 % :
-- un pic court et fort d'un cote, une journee entiere un peu degradee de l'autre.
