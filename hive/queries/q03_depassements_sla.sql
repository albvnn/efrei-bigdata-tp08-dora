-- q03 : depassements de SLA par application, sur la zone processed
-- lancement : beeline -u "$BEELINE_URL" -n "$HDFS_USER" -f hive/queries/q03_depassements_sla.sql
-- prerequis : un run spark complet puis hive/99_repair_partitions.sql
--
-- ce qu'on cherche : quelles applis depassent le plus souvent leur SLA de temps de reponse (sla_ms),
-- si ca change d'un mois a l'autre, et si le flag is_sla_breach fourni dans les logs est fiable.
-- depassement = response_time_ms > sla_ms du contrat (sla_breach_calc, calcule par spark).
--
-- 1 et 2 lisent kpi_app_daily (1 080 lignes, deja agregees par spark) : quelques secondes.
-- 3 et 4 lisent logs_enriched (900 000 lignes, Parquet) : on ne lit que les colonnes utiles.
--
-- hive.auto.convert.join=false : meme probleme de map join que dans q02 (MapredLocalTask, return code 1)

SET hive.auto.convert.join=false;

USE dora;

-- 1. top des applications par taux de depassement du SLA sur toute la periode
-- on refait le taux avec les sommes (et pas la moyenne des taux journaliers)
SELECT k.app_id,
       s.sla_ms,
       sum(k.nb_events)                                          AS nb_events,
       sum(k.nb_sla_breach)                                      AS nb_sla_breach,
       round(100 * sum(k.nb_sla_breach) / sum(k.nb_events), 2)   AS sla_breach_pct
FROM dora.kpi_app_daily k
JOIN dora.ref_sla_contracts s ON s.app_id = k.app_id
GROUP BY k.app_id, s.sla_ms
ORDER BY sla_breach_pct DESC;

-- resultat observe (12 lignes) :
--   mobile-backend    500 ms | 22 679 / 75 472 | 30,05 %   <- en tete
--   risk-engine       250 ms |                 | 29,89 %
--   ticketing-api     900 ms |                 | 29,88 %
--   ...
--   notification-api  900 ms | 21 790 / 74 929 | 29,08 %   <- le moins en depassement
-- environ 30 % des requetes depassent leur SLA, pour toutes les applis, que le SLA soit de 250 ms ou 1 500 ms :
-- les temps de reponse du jeu de donnees sont generes proportionnellement au SLA de chaque appli.

-- 2. evolution par mois : taux global et appli la plus en depassement de chaque mois
WITH par_mois AS (
    SELECT event_month,
           app_id,
           sum(nb_sla_breach) / sum(nb_events) AS taux
    FROM dora.kpi_app_daily
    GROUP BY event_month, app_id
),
global AS (
    SELECT event_month,
           round(100 * sum(nb_sla_breach) / sum(nb_events), 2) AS sla_breach_pct
    FROM dora.kpi_app_daily
    GROUP BY event_month
),
classement AS (
    SELECT event_month, app_id, taux,
           row_number() OVER (PARTITION BY event_month ORDER BY taux DESC) AS rang
    FROM par_mois
)
SELECT g.event_month,
       g.sla_breach_pct,
       c.app_id                  AS pire_appli,
       round(100 * c.taux, 2)    AS pire_appli_pct
FROM global g
JOIN classement c ON c.event_month = g.event_month AND c.rang = 1
ORDER BY g.event_month;

-- resultat observe :
--   2025-12 | 29,69 % | ticketing-api  29,95 %
--   2026-01 | 29,70 % | mobile-backend 30,22 %
--   2026-02 | 29,67 % | mobile-backend 30,06 %
-- aucune tendance d'un mois a l'autre, l'ecart entre la pire appli et la moyenne reste sous 1 point.

-- 3. le flag is_sla_breach fourni est-il egal au calcul response_time_ms > sla_ms ?
-- ecart attendu : 0 (c'est aussi l'alerte qualite SLA_FLAG_MISMATCH du pipeline)
SELECT count(*)                                                                   AS nb_events,
       sum(CASE WHEN is_sla_breach THEN 1 ELSE 0 END)                             AS nb_flag_fourni,
       sum(CASE WHEN sla_breach_calc THEN 1 ELSE 0 END)                           AS nb_calcule,
       sum(CASE WHEN is_sla_breach <> sla_breach_calc THEN 1 ELSE 0 END)          AS nb_ecarts,
       sum(CASE WHEN is_sla_breach IS NULL OR sla_breach_calc IS NULL THEN 1 ELSE 0 END) AS nb_null
FROM dora.logs_enriched;

-- resultat observe : 900 000 evenements, 267 149 depassements fournis = 267 149 calcules,
-- 0 ecart, 0 null. Le flag fourni est fiable, on peut l'utiliser directement.

-- 4. p95 du temps de reponse compare au SLA de chaque appli
-- percentile_approx sur les logs (et pas la moyenne des p95 journaliers de kpi_app_daily)
SELECT app_id,
       max(sla_ms)                                                           AS sla_ms,
       percentile_approx(response_time_ms, 0.5)                              AS p50_rt,
       percentile_approx(response_time_ms, 0.95)                             AS p95_rt,
       round(percentile_approx(response_time_ms, 0.95) / max(sla_ms), 1)     AS p95_sur_sla
FROM dora.logs_enriched
GROUP BY app_id
ORDER BY p95_sur_sla DESC;

-- resultat observe : p95 entre 3,2 et 3,4 fois le SLA pour toutes les applis, mediane a ~0,8 fois le SLA
--   payment-api   SLA 250 ms  | p50 196 ms | p95 845 ms  | 3,4x   <- appli critique, la pire
--   risk-engine   SLA 250 ms  | p50 196 ms | p95 818 ms  | 3,3x
--   crm-sync      SLA 1500 ms | p50 1178 ms| p95 4802 ms | 3,2x
-- la moitie des requetes passe sous le SLA mais 5 % prennent plus de 3 fois le temps prevu :
-- c'est la queue de distribution qui fait les 30 % de depassement, pas un decalage general.
