# Analyse des indicateurs

Ce qu'on retient des indicateurs calculés sur les 90 jours du jeu Docker (900 000 logs, 12 applications, 6 équipes).
Les chiffres viennent des tables `processed` (Spark) et des requêtes `hive/queries/q01` à `q05` ;
les sorties complètes sont dans `docs/resultats.md`.

En résumé :

- le système est **stable mais dégradé en permanence** : ~8 % de 5xx et ~30 % de requêtes hors SLA, tous les jours, pour toutes les applis ;
- les écarts entre applis sont faibles, les vrais problèmes sont des **journées de pic** qui reviennent aux mêmes dates ;
- **Payments** est l'équipe à surveiller (appli critique, taux de 5xx le plus haut, le plus d'heures en incident) ;
- les déploiements **n'expliquent pas** les pics, et `canary` est la stratégie qui se comporte le mieux ;
- plusieurs résultats viennent du jeu de données lui-même (synthétique) plus que d'un comportement réel : on les signale à chaque fois.

## 1. Vue d'ensemble

| Indicateur | Valeur sur 90 jours |
|---|---:|
| Événements | 900 000 (10 000 par jour, tous les jours) |
| Erreurs serveur (5xx) | 71 619, soit 7,96 % |
| Erreurs client (4xx) | 108 804, soit 12,09 % |
| Requêtes au-dessus du SLA | 267 149, soit 29,68 % |
| Disponibilité calculée | ~92 % pour toutes les applis, cible 99 à 99,5 % |
| Incidents détectés | 149 (114 d'une heure, 35 d'une journée) |
| Déploiements | 48, tous entre le 05/01 et le 20/01/2026 |

Le volume est parfaitement régulier (q01 : 10 000 événements chaque jour, aucun jour à plus de 10 % de la moyenne) :
pas de trou de collecte ni de jour en double, mais aussi un premier signe que les données sont générées.

## 2. Applications

| Application | Criticité | 5xx | Dispo moyenne | Pire jour | SLA | % hors SLA | p95 / SLA | Incidents |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| payment-api | critical | 8,35 % | 91,64 % | 89,25 % | 250 ms | 29,68 % | 3,4 | 14 |
| ticketing-api | medium | 8,30 % | 91,70 % | 89,94 % | 900 ms | 29,88 % | 3,2 | 7 |
| risk-engine | critical | 8,05 % | 91,95 % | 89,89 % | 250 ms | 29,89 % | 3,3 | 13 |
| billing-worker | high | 8,05 % | 91,95 % | 89,65 % | 500 ms | 29,66 % | 3,3 | 14 |
| datalake-ingest | high | 8,04 % | 91,95 % | 89,98 % | 500 ms | 29,84 % | 3,2 | 12 |
| fraud-detector | high | 7,98 % | 92,02 % | 90,22 % | 500 ms | 29,73 % | 3,3 | 11 |
| notification-api | medium | 7,95 % | 92,05 % | 89,99 % | 900 ms | 29,08 % | 3,3 | 15 |
| auth-service | critical | 7,88 % | 92,11 % | 90,94 % | 250 ms | 29,46 % | 3,2 | 7 |
| crm-sync | low | 7,77 % | 92,23 % | 90,34 % | 1 500 ms | 29,59 % | 3,2 | 10 |
| metrics-api | medium | 7,78 % | 92,22 % | 90,10 % | 900 ms | 29,88 % | 3,2 | 16 |
| mobile-backend | high | 7,70 % | 92,29 % | 89,94 % | 500 ms | 30,05 % | 3,2 | 14 |
| identity-portal | medium | 7,63 % | 92,37 % | 90,45 % | 900 ms | 29,45 % | 3,2 | 16 |

**Applications problématiques.**

- **payment-api** : la plus en erreur (8,35 % de 5xx), la plus loin de sa cible (91,64 % pour 99,5 %), le pire jour
  de tout le jeu (89,25 %) et le p95 le plus éloigné de son SLA (845 ms pour 250 ms). C'est aussi une appli **critique** :
  ses 14 incidents sont tous P1. C'est la première à traiter.
- **risk-engine** et **auth-service** : les deux autres applis critiques. Leurs taux sont dans la moyenne, mais
  leur cible est la plus haute (99,5 %) et leurs incidents remontent en P1 (13 et 7).
- **billing-worker** : taux moyen, mais 9 journées entières d'incident, le plus grand nombre (voir 4).

**Ce que ça ne montre pas.** Entre la meilleure et la pire appli, il y a 0,7 point de 5xx et 1 point de dépassement
de SLA. Sur 90 jours, aucune appli n'est franchement mauvaise ou bonne : le classement change peu de choses,
ce sont les jours de pic qui font la différence.

## 3. Équipes

| Équipe | Applis | 5xx | Dispo | Incidents | dont P1 | Heures en incident | Coût de run (90 j) | Coût / incident |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Payments | payment-api, billing-worker | 8,20 % | 91,80 % | 28 | 14 | 327 | 103 562 € | 3 699 € |
| Mobile | mobile-backend, notification-api | 7,83 % | 92,17 % | 29 | 0 | 190 | 73 973 € | 2 551 € |
| Data Platform | datalake-ingest, metrics-api | 7,91 % | 92,09 % | 28 | 0 | 78 | 150 411 € | 5 372 € |
| Risk | risk-engine, fraud-detector | 8,02 % | 91,98 % | 24 | 13 | 93 | 128 219 € | 5 342 € |
| Identity | auth-service, identity-portal | 7,76 % | 92,24 % | 23 | 7 | 161 | 88 767 € | 3 859 € |
| Support | ticketing-api, crm-sync | 8,03 % | 91,97 % | 17 | 0 | 113 | 44 384 € | 2 611 € |

(coût de run = budget run annuel / 365 × 90 jours ; coût par incident = coût de run / nombre d'incidents.)

- **Payments** est l'équipe à surveiller : le taux de 5xx le plus haut, 14 incidents P1 et **327 heures en incident**,
  presque deux fois plus que la suivante (Mobile, 190 h). Ses deux applis sont dans le haut du tableau (payment-api 1re en erreurs,
  billing-worker 9 journées d'incident).
- **Risk** a presque autant de P1 (13) mais des incidents courts (93 h) : des pics d'une heure, pas des journées dégradées.
- **Data Platform** et **Risk** ont le coût par incident le plus élevé (~5 300 €) : leur budget run est le plus gros,
  pas leur fiabilité la plus mauvaise. Ce ratio sert à comparer, pas à chiffrer un vrai coût : le budget run
  paie aussi tout ce qui fonctionne.
- Le p95 par équipe (de 1 080 ms à 3 575 ms, `q04`) dépend surtout du SLA des applis de l'équipe
  (Support porte crm-sync à 1 500 ms), pas de sa qualité de service.

## 4. Pics d'erreurs récurrents

Les incidents d'une journée entière (35) tombent toujours aux mêmes dates du mois :

| Application | Journées anormales | Taux de 5xx ce jour-là (moyenne de l'appli ~8 %) |
|---|---|---:|
| payment-api | 07/12, 07/01, 17/01, 07/02 | 10,75 % |
| billing-worker | 13/12, 23/01, 13/02 | 10,35 % |
| billing-worker | 05/12, 05/01, 15/01, 05/02 | 9,70 % |
| billing-worker | 25/12, 25/02 | 9,44 % |
| identity-portal | 12/12, 27/12, 29/12, 22/01, 12/02, 27/02 | ~9,5 % |
| mobile-backend | 25/12, 26/12, 25/02, 26/02 | ~10 % |

**Interprétation.** Le pic de payment-api le 7 revient trois mois de suite avec exactement les mêmes chiffres
(828 événements, 89 erreurs 5xx, p95 de 1 062 ms) et la même cause principale (`DEPENDENCY_DOWN` sur `redis`).
En réalité, ce serait le signe d'un traitement planifié (batch mensuel, facturation) qui sature une dépendance
partagée : à creuser côté redis.

**Limite.** Dans ce jeu, la répétition est trop exacte pour être naturelle : chaque appli n'a que 29 à 31
profils journaliers différents sur 90 jours (`kpi_app_daily`). Les données d'un mois sont rejouées le mois suivant.
On retrouve donc les pics prévus par le générateur, pas une tendance.

**Pourquoi ces pics ne sortent qu'au niveau du jour.** Un jour de pic, c'est +2,5 points de 5xx répartis sur
toute la journée. Avec ~35 appels par heure et par appli, aucune heure prise seule ne dépasse la normale de plus de
3 écarts-types. Sur 24 h le bruit se lisse et un seuil à 2 écarts-types les retrouve. C'est pour ça que la détection
a deux niveaux (`spark/dora/incidents.py`).

**Les incidents d'une heure** (114) ont ~25 % de 5xx sur 20 à 45 appels. Sur 25 920 heures et avec des échantillons aussi petits
(distribution très asymétrique), un seuil à 3 écarts-types laisse passer par hasard plusieurs dizaines à une centaine d'heures : ces incidents sont surtout le bruit statistique
de petits échantillons, à confirmer avant d'alerter quelqu'un. Les incidents « jour » sont les vrais signaux.

## 5. SLA : ~30 % de dépassements partout

| Constat | Valeur |
|---|---|
| Requêtes au-dessus du SLA | 29,08 % (notification-api) à 30,05 % (mobile-backend) |
| Par mois | 29,69 % / 29,70 % / 29,67 % |
| Médiane du temps de réponse | ~0,8 × SLA pour toutes les applis |
| p95 du temps de réponse | 3,2 à 3,4 × SLA pour toutes les applis |
| Flag `is_sla_breach` fourni contre recalcul | 267 149 des deux côtés, 0 écart |

Le taux est le même que le SLA soit de 250 ms ou de 1 500 ms, et il ne bouge pas d'un mois à l'autre.
La moitié des requêtes passe largement sous le SLA, mais la queue est très longue : 5 % prennent plus de
3 fois le temps prévu.

**Deux lectures possibles :**

- **SLA irréalistes** : les contrats sont fixés sur la médiane et pas sur le p95. Un SLA crédible serait un
  p95 visé (par exemple « 95 % des requêtes sous 900 ms » pour payment-api), pas un temps qu'une requête sur trois dépasse ;
- **données synthétiques** : les temps de réponse sont générés proportionnellement au SLA de chaque appli,
  d'où le même rapport p95 / SLA partout.

Les deux vont ensemble ici. Conséquence pratique : **comparer le p95 au SLA ne sert à rien pour détecter
un incident** (toutes les heures seraient en incident). La détection compare chaque appli à sa propre normale.

Le flag `is_sla_breach` des logs est fiable (0 écart avec le recalcul) : l'alerte `SLA_FLAG_MISMATCH` reste à 0.

## 6. Disponibilité : sous la cible partout

| | Valeur |
|---|---:|
| Disponibilité moyenne | 91,64 % (payment-api) à 92,37 % (identity-portal) |
| Cible du contrat | 99,0 % ou 99,5 % |
| Jours où une appli atteint sa cible | 0 sur 1 080 |

La disponibilité est calculée côté appels : `100 × (1 − part de 5xx)`. Avec ~8 % de 5xx chaque jour,
elle ne peut pas approcher 99 %. Atteindre la cible demanderait de diviser les 5xx par 8 à 16.

**Interprétation.** Pour une vraie prod, 8 % de 5xx en continu serait un incident majeur permanent : le jeu
contient beaucoup plus d'erreurs qu'un système réel. On ne peut donc pas conclure « aucune appli ne tient son
contrat », seulement que **l'indicateur est en place** et qu'il donnerait des chiffres exploitables sur des données
réelles. La disponibilité « temps » (minutes sans panne) n'est pas calculable : il n'y a pas de sondes ni de pannes
franches dans les logs, seulement des erreurs réparties.

## 7. Déploiements et incidents

### Métriques DORA

| Métrique | Valeur | Commentaire |
|---|---|---|
| Deployment frequency | 1,87 / semaine pour chaque appli | 4 déploiements par appli, tous le 05, 10, 15 et 20/01 à 9 h |
| Change failure rate | 8 déploiements sur 48 (17 %) | 4 applis à 50 %, 8 applis à 0 % |
| MTTR (tous incidents) | 1,0 h à 15,8 h selon l'appli | tiré vers le haut par les incidents « jour » de 24 h |
| MTTR (incidents horaires) | ~1 h partout | un incident horaire dure presque toujours 1 h |
| Lead time for changes | non calculable | pas de date de commit dans les données |

La fréquence est identique pour tout le monde, parce que le calendrier de déploiement l'est : elle ne départage
pas les équipes.

### Les déploiements causent-ils les pics ?

**Non, d'après les données :**

- les 8 déploiements « en échec » le sont tous à cause d'un incident d'**une heure**, donc d'un incident qui peut être
  du bruit (voir 4) ;
- aucune journée de pic ne commence après un déploiement. Deux déploiements de billing-worker (05/01 et 15/01 à 9 h)
  tombent un jour de pic, mais le même pic existe aussi le 05/12 et le 05/02, sans déploiement ;
- en moyenne, le taux de 5xx est de 7,99 % dans les 24 h avant un déploiement et de 7,95 % dans les 24 h après.
  17 déploiements sur 48 sont suivis d'une hausse, 31 d'une baisse ou d'une stabilité.

Les pics suivent le calendrier du mois, pas les mises en production.

### Comparaison par stratégie

| Stratégie | Déploiements | En échec | 5xx 24 h avant | 5xx 24 h après | Écart |
|---|---:|---:|---:|---:|---:|
| canary | 13 | 8 % | 8,31 % | 7,62 % | −0,69 pt |
| rolling | 16 | 25 % | 7,86 % | 7,73 % | −0,13 pt |
| blue_green | 19 | 16 % | 7,89 % | 8,36 % | +0,47 pt |

`canary` est la stratégie qui se comporte le mieux : le moins d'échecs et une baisse des erreurs après le déploiement.
C'est cohérent avec son principe (on expose d'abord une petite partie du trafic et on arrête si ça se passe mal).
`blue_green` est la seule stratégie suivie d'une hausse des 5xx.

**Prudence.** 13 à 19 déploiements par stratégie, et des échecs comptés sur des incidents d'une heure :
une différence de 1 ou 2 déploiements change le classement. C'est une tendance à vérifier sur plus de déploiements,
pas une preuve.

## 8. Qualité des données : ce que le pipeline a relevé

| Constat | Valeur | Conséquence |
|---|---:|---|
| Lignes rejetées sur le jeu fourni | 0 | le format est propre, les règles sont testées avec les lignes de test (`docs/qualite_audit.md`) |
| 5xx sans code d'erreur (`ERROR_WITHOUT_CODE`) | 35 647 (49,8 % des 5xx) | l'analyse par code d'erreur ne porte que sur la moitié des erreurs |
| Codes d'erreur sur des 4xx | 54 690 (50 % des 4xx) | `HTTP_500` ou `TIMEOUT` sur une réponse 4xx : le code est peu fiable |
| Événements avant leur déploiement (`EVENT_BEFORE_DEPLOY`) | 428 554 (47,6 %) | voir ci-dessous |
| `severity` | `ERROR` = exactement les 5xx, `WARN` = exactement les 4xx | la sévérité n'apporte rien de plus que le statut |

**Dates de déploiement incohérentes.** Chaque log porte un `deployment_id`, mais 47,6 % des événements sont datés
**avant** le déploiement qu'ils référencent :

| Mois | Événements avant leur déploiement |
|---|---:|
| décembre 2025 | 100 % |
| janvier 2026 | 38,2 % |
| février 2026 | 0 % |

Tous les déploiements ont lieu en janvier, mais les logs de décembre en portent déjà les identifiants. Le
`deployment_id` des logs n'est donc pas la version réellement en production au moment de l'événement.
C'est pour ça que :

- `EVENT_BEFORE_DEPLOY` est une **alerte** et pas un rejet : rejeter ces lignes ferait perdre la moitié des données,
  alors que tout le reste de la ligne est exploitable ;
- l'analyse avant / après déploiement (7) se base sur `deployed_at` du référentiel et sur l'heure des logs,
  pas sur le `deployment_id` des logs ;
- `minutes_since_deploy` est négatif pour ces lignes : la colonne est gardée mais à lire avec cette réserve.

## 9. Interprétation technique

- **Le partitionnement suit les questions posées.** Les analyses filtrent sur une date ou une période :
  `logs_enriched` est partitionnée par `event_date`, et un filtre sur un jour ne lit qu'un dossier sur 90
  (`q05`, `EXPLAIN DEPENDENCY` : 1 partition contre 90). Les questions « une appli sur toute la période » passent
  par `kpi_app_daily` (1 080 lignes) au lieu de relire les 900 000 logs.
- **Sur ce volume, Hive est limité par le lancement des jobs**, pas par la lecture : 16 s pour un jour, 18 s pour
  les 90 jours. Le pruning et Parquet feraient la différence sur le cluster ou sur un vrai volume, pas ici.
- **Parquet divise la place par 3,5** (293 Mo de CSV contre 85 Mo pour `logs_enriched`), alors que la table a 20
  colonnes de plus : les colonnes venues des référentiels se répètent et se compressent très bien.
- **Pré-agréger dans Spark** (KPIs, incidents, métriques DORA) rend les requêtes Hive de pilotage légères (`q03` et
  `q04` lisent surtout des tables de quelques centaines de lignes) et évite de refaire les jointures à chaque requête.
- **HBase ne sert qu'aux accès par clé** (incident, statut, requête, événements récents) : moins de 100 000 lignes
  en tout, des réponses en 10 à 20 ms contre 15 s minimum pour Hive dans le conteneur.

## 10. Limites

- **Données synthétiques** : volume constant, profils journaliers rejoués d'un mois à l'autre, temps de réponse
  proportionnels au SLA, taux d'erreur très élevé. Les tendances observées décrivent le générateur au moins
  autant que des applications.
- **Seuils réglés à la main** : 3 écarts-types et 20 appels minimum par heure, 2 écarts-types par jour.
  Ils ont été choisis pour retrouver les pics connus sans noyer le reste ; un autre jeu demanderait de les recalibrer.
  Les incidents d'une heure sont en bonne partie du bruit.
- **Baseline calculée sur toute la période**, pics compris : sur des données réelles, il faudrait une baseline
  glissante (par exemple les 4 semaines précédentes) pour suivre l'évolution normale d'une appli.
- **Pas de lead time** (pas de date de commit), et peu de déploiements (48, sur 15 jours) pour comparer les stratégies.
- **Disponibilité côté appels seulement** : pas de mesure du temps de panne.
- **Budget** : un seul budget annuel (2026) par équipe, appliqué aussi aux jours de décembre 2025 ;
  les coûts par incident sont des ordres de grandeur pour comparer les équipes.
- **Codes d'erreur peu fiables** (moitié des 5xx sans code, codes présents sur des 4xx) : les analyses par
  `error_code` sont indicatives.
