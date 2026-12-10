# Qualité des données et audit

Ce document décrit les contrôles appliqués aux logs bruts avant les traitements, ce qu'on fait des lignes en erreur,
et comment relire ce qui s'est passé pendant un run.
Code : `spark/dora/quality.py` (règles) et `spark/dora/audit.py` (résumé d'exécution).

## 1. Principe : rejet ou alerte

Chaque ligne lue dans `raw/application_logs` passe deux séries de contrôles, juste après la lecture et avant l'enrichissement :

- **rejet** : la ligne est inutilisable ou fausserait les calculs. Elle ne va pas dans `processed`,
  elle est écrite dans `audit/rejects/` avec le ou les motifs. Rien n'est supprimé sans trace.
- **alerte** : la ligne est suspecte mais reste exploitable. Elle est gardée, et on compte seulement
  le nombre de cas dans le résumé d'exécution.

Une ligne peut avoir plusieurs motifs de rejet : ils sont tous gardés, séparés par `|`
(ex. `INVALID_STATUS|NEGATIVE_VALUE`). Toutes les règles sont évaluées en un seul passage :
chaque règle donne son code ou `null`, `array_compact` garde les codes trouvés, et la ligne est rejetée si la liste n'est pas vide.

On ne modifie jamais `raw/` : si une règle est trop stricte, on corrige le code et on relance, les données d'origine sont toujours là.

## 2. Règles de rejet

| Code | Condition | Pourquoi un rejet |
|---|---|---|
| `CORRUPT_LINE` | Spark n'a pas pu lire la ligne avec le schéma (colonne `_corrupt_record` non nulle) : champ manquant, texte dans une colonne numérique, date impossible | la ligne n'a pas le bon format, ses valeurs ne sont pas fiables |
| `MISSING_REQUIRED` | `event_id`, `event_ts`, `app_id`, `status_code` ou `response_time_ms` vide | sans ces colonnes on ne peut ni dédoublonner, ni dater, ni rattacher à une appli, ni calculer les KPIs |
| `INVALID_STATUS` | `status_code` hors de 100 à 599 | ce n'est pas un code HTTP, le taux d'erreur serait faux |
| `NEGATIVE_VALUE` | `response_time_ms`, `bytes_in`, `bytes_out` ou `retry_count` < 0 | impossible physiquement, fausse les moyennes et les percentiles |
| `INVALID_SEVERITY` | `severity` hors de `INFO`, `WARN`, `ERROR` (sensible à la casse) | les comptes d'erreurs par sévérité seraient faux |
| `DATE_MISMATCH` | `to_date(event_ts)` ≠ `event_date`, ou `event_date` ne correspond pas au dossier `year/month/day` | la ligne serait rangée dans la mauvaise partition, et le pruning sur la date ne la retrouverait pas |
| `UNKNOWN_APP` | `app_id` absent du référentiel `applications` | pas d'équipe, pas de SLA, pas de budget : l'enrichissement donnerait une ligne vide |
| `DUPLICATE_EVENT` | même `event_id` déjà vu : on garde la première occurrence (`row_number` trié par `event_ts`, puis le jeu fourni avant le jeu de test) | un événement compté deux fois gonfle les volumes et les taux |

Une ligne corrompue a souvent aussi `MISSING_REQUIRED` : quand Spark n'arrive pas à lire un champ, il le met à `null`
(ex. `status_code = abc` donne `status_code` null, une date `2026-13-45` donne `event_ts` null).

## 3. Alertes

| Code | Condition | Pourquoi seulement une alerte |
|---|---|---|
| `SLA_FLAG_MISMATCH` | `is_sla_breach` fourni ≠ `response_time_ms > sla_ms` | on recalcule de toute façon `sla_breach_calc` dans l'enrichissement, la ligne reste utilisable |
| `ERROR_WITHOUT_CODE` | réponse 5xx avec `error_code` vide | l'erreur est bien comptée dans le taux de 5xx, il manque seulement le détail |
| `UNKNOWN_DEPLOYMENT` | `deployment_id` renseigné mais absent du référentiel `deployments` | la ligne compte pour les KPIs, seule l'analyse par déploiement est impossible |
| `TEAM_MISMATCH` | `team_id` de la ligne ≠ équipe de l'appli dans le référentiel | l'appli est connue, on peut retrouver la bonne équipe ; à corriger côté source |
| `EVENT_BEFORE_DEPLOY` | `event_ts` < `deployed_at` du `deployment_id` de la ligne | voir ci-dessous |

**Cas de `EVENT_BEFORE_DEPLOY`.** Les 48 déploiements du référentiel sont tous datés entre le 05/01 et le 20/01/2026,
alors que les logs vont du 01/12/2025 au 28/02/2026. Résultat : 428 554 lignes sur 900 000 (47,6 %) portent un `deployment_id`
qui n'existait pas encore. C'est une incohérence du jeu de données, pas des lignes fausses : les temps de réponse et les codes
HTTP sont normaux. En faire un rejet ferait perdre la moitié des données et tout décembre. On garde donc les lignes, on compte le cas,
et on le signale ici. Pour l'analyse avant / après déploiement, on utilise `deployed_at` du référentiel, pas le `deployment_id` des logs.

**Limite des alertes.** Une ligne en alerte entre dans les calculs telle quelle. Exemple avec le jeu de test : la ligne `TEAM_MISMATCH`
avec `team_id = team_inconnue` crée une ligne de plus dans `kpi_team_daily` (541 au lieu de 540) et dans `kpi_app_daily` (1 081 au lieu de 1 080).
Sur le jeu fourni, `TEAM_MISMATCH` vaut 0 donc le problème ne se pose pas.

## 4. Résultats observés

| | Jeu fourni seul | Jeu fourni + `--with-quality-samples` |
|---|---|---|
| Lignes lues | 900 000 | 900 024 |
| Lignes valides | 900 000 | 900 006 |
| Lignes rejetées | 0 | 18 |
| `ERROR_WITHOUT_CODE` | 35 647 | 35 648 |
| `EVENT_BEFORE_DEPLOY` | 428 554 | 428 554 |
| autres alertes | 0 | 1 chacune |

Le jeu fourni est propre : aucun rejet. Pour vérifier que les règles marchent quand même, `tests/quality_samples/application_logs_bad.csv`
contient 24 lignes construites à partir de vraies lignes du 28/02/2026, avec une erreur volontaire par ligne
(l'`event_id` dit ce qui est testé : `test-statut-999`, `test-temps-negatif`...). `01_load_hdfs.sh` les dépose dans
`raw/quality_samples/`, à part des données fournies, et le pipeline ne les lit qu'avec `--with-quality-samples`.

Sur ces 24 lignes : 18 rejets couvrant les 8 motifs (CORRUPT_LINE 3, MISSING_REQUIRED 5, NEGATIVE_VALUE 4, INVALID_STATUS 3,
INVALID_SEVERITY 2, DATE_MISMATCH 2, DUPLICATE_EVENT 2, UNKNOWN_APP 1), et 6 lignes gardées : une ligne valide,
une par alerte (sauf `EVENT_BEFORE_DEPLOY`), et la première occurrence de `test-doublon`.
Le total des motifs (22) dépasse le nombre de lignes rejetées (18) car 4 lignes ont deux motifs.

## 5. Où sont les rejets et comment les relire

Les rejets d'un run sont dans `ROOT/audit/rejects/run_id=<run_id>/`, en Parquet (un seul fichier, il y a peu de lignes).
Un dossier par run : on garde l'historique, et relancer avec le même `run_id` remplace seulement ce dossier.

Colonnes : toutes les colonnes du log brut, plus :

| Colonne | Contenu |
|---|---|
| `_corrupt_record` | la ligne CSV d'origine quand elle n'a pas pu être lue, `null` sinon |
| `year`, `month`, `day` | le dossier `raw` d'où vient la ligne |
| `source` | `application_logs` (jeu fourni) ou `quality_samples` (jeu de test) |
| `reject_reason` | le ou les motifs, séparés par `\|` |
| `rejected_at` | date du rejet |
| `run_id` | pas stocké dans le fichier, c'est le nom du dossier : Spark et Hive le lisent comme colonne de partition |

**Avec Spark** (pyspark dans le conteneur) :

```python
rejets = spark.read.parquet("/user/hadoop/datalake/audit/rejects")
rejets.filter("run_id = '20261210_qualite'") \
      .select("event_id", "app_id", "status_code", "source", "reject_reason") \
      .orderBy("reject_reason").show(truncate=False)
```

Extrait du résultat (run avec `--with-quality-samples`) :

```text
+----------------------+---------------+-----------+---------------+-----------------------------+
|event_id              |app_id         |status_code|source         |reject_reason                |
+----------------------+---------------+-----------+---------------+-----------------------------+
|test-ts-invalide      |identity-portal|200        |quality_samples|CORRUPT_LINE|MISSING_REQUIRED|
|test-ligne-coupee     |datalake-ingest|NULL       |quality_samples|CORRUPT_LINE|MISSING_REQUIRED|
|test-mauvais-dossier  |risk-engine    |200        |quality_samples|DATE_MISMATCH                |
|test-statut-42        |payment-api    |42         |quality_samples|INVALID_STATUS               |
|test-plusieurs-erreurs|datalake-ingest|42         |quality_samples|INVALID_STATUS|NEGATIVE_VALUE|
|NULL                  |billing-worker |200        |quality_samples|MISSING_REQUIRED             |
|test-app-fantome      |app-fantome    |200        |quality_samples|UNKNOWN_APP                  |
...
```

**Avec Hive** : table `dora.audit_rejects` (`hive/05_audit_tables.sql`), partitionnée par `run_id`.
Après un run, relancer `99_repair_partitions.sql` (fait par `03_create_hive.sh` et `run_all.sh`) pour que Hive voie le nouveau dossier.

```sql
-- rejets d'un run
SELECT event_id, source, reject_reason
FROM dora.audit_rejects
WHERE run_id = '20261210_qualite';

-- nombre de rejets par run
SELECT run_id, count(*) AS nb_rejets
FROM dora.audit_rejects
GROUP BY run_id;
```

Le décompte par motif sur le dernier run est en exemple à la fin de `hive/05_audit_tables.sql`.

## 6. Résumé d'exécution

Chaque run écrit un résumé dans `ROOT/audit/runs/run_id=<run_id>/`, sous deux formes :

- un Parquet d'une ligne, à plat, lu par la table Hive `dora.audit_runs`. Les détails (motifs, alertes, sorties, arguments)
  sont des chaînes JSON, à lire avec `get_json_object` : les `map` et `struct` imbriqués passent mal entre Spark et Hive ;
- `_resume.json`, le même contenu lisible directement avec `hdfs dfs -cat`. Le `_` au début du nom fait que Spark et Hive
  ignorent ce fichier quand ils lisent le dossier.

Le résumé est aussi affiché à la fin du log Spark (`logs/spark_<run_id>.log`).

Le pipeline est dans un `try / finally` : si un run plante, le résumé est quand même écrit avec `status = FAILED`, le message d'erreur
(coupé à 2 000 caractères) et les compteurs déjà remplis. On voit donc jusqu'où le run est allé.

Exemple réel, run complet avec `--with-quality-samples` (ici écrit dans une racine de test `/tmp/t34root`) :

```bash
hdfs dfs -cat /tmp/t34root/audit/runs/run_id=20261210_qualite/_resume.json
```

```json
{
  "run_id": "20261210_qualite",
  "status": "SUCCESS",
  "error": null,
  "started_at": "2026-12-10T17:44:57",
  "ended_at": "2026-12-10T17:45:51",
  "duration_s": 54.5,
  "spark_app_id": "local-1796924697427",
  "master": "local[*]",
  "args": {
    "root": "/tmp/t34root",
    "start_date": null,
    "end_date": null,
    "run_id": "20261210_qualite",
    "with_quality_samples": true,
    "skip_hbase_export": true
  },
  "rows_read": 900024,
  "rows_valid": 900006,
  "rows_rejected": 18,
  "rows_enriched": 900006,
  "rejects_by_reason": {
    "CORRUPT_LINE": 3,
    "MISSING_REQUIRED": 5,
    "INVALID_STATUS": 3,
    "NEGATIVE_VALUE": 4,
    "INVALID_SEVERITY": 2,
    "DATE_MISMATCH": 2,
    "UNKNOWN_APP": 1,
    "DUPLICATE_EVENT": 2
  },
  "alerts_by_type": {
    "SLA_FLAG_MISMATCH": 1,
    "ERROR_WITHOUT_CODE": 35648,
    "UNKNOWN_DEPLOYMENT": 1,
    "TEAM_MISMATCH": 1,
    "EVENT_BEFORE_DEPLOY": 428554
  },
  "outputs": [
    {"name": "rejects", "path": "/tmp/t34root/audit/rejects/run_id=20261210_qualite", "rows": 18, "files": 1, "size_mb": 0.01},
    {"name": "logs_enriched", "path": "/tmp/t34root/processed/logs_enriched", "rows": 900006, "files": 90, "size_mb": 88.89},
    {"name": "kpi_app_daily", "path": "/tmp/t34root/processed/kpi_app_daily", "rows": 1081, "files": 3, "size_mb": 0.08},
    {"name": "kpi_team_daily", "path": "/tmp/t34root/processed/kpi_team_daily", "rows": 541, "files": 3, "size_mb": 0.04},
    {"name": "incidents", "path": "/tmp/t34root/processed/incidents", "rows": 149, "files": 3, "size_mb": 0.03},
    {"name": "dora_metrics", "path": "/tmp/t34root/processed/dora_metrics", "rows": 12, "files": 1, "size_mb": 0.01},
    {"name": "dora_deployments", "path": "/tmp/t34root/processed/dora_deployments", "rows": 48, "files": 1, "size_mb": 0.01}
  ]
}
```

(les entrées de `outputs` sont mises sur une ligne chacune ici pour la lisibilité, le fichier les écrit sur plusieurs lignes)

Ce qu'on vérifie dessus :

- `rows_valid + rows_rejected = rows_read` (900 006 + 18 = 900 024). Le pipeline le contrôle aussi et s'arrête si ce n'est pas le cas ;
- `rows_enriched = rows_valid` : l'enrichissement ne perd ni ne duplique aucune ligne (les jointures sont en `left`) ;
- le nombre de fichiers par sortie : 90 fichiers pour `logs_enriched`, un par jour, et pas des milliers de petits fichiers.

Historique de tous les runs dans Hive :

```sql
SELECT run_id, status, duration_s, rows_read, rows_rejected,
       get_json_object(alerts_by_type, '$.EVENT_BEFORE_DEPLOY') AS event_before_deploy
FROM dora.audit_runs
ORDER BY run_id;
```

## 7. Retrouver « pourquoi telle ligne a disparu »

On part de l'`event_id` (ou du `request_id` si l'`event_id` est vide).

**1. La ligne est-elle dans les rejets ?**

```sql
SELECT run_id, source, reject_reason, rejected_at
FROM dora.audit_rejects
WHERE event_id = 'test-statut-42';
```

Si oui, `reject_reason` donne la règle (section 2), et `run_id` le run qui l'a rejetée.
Pour une ligne corrompue, `_corrupt_record` contient la ligne CSV telle qu'elle était dans le fichier.
Si l'`event_id` est vide (`MISSING_REQUIRED`), chercher par une autre colonne, par exemple `request_id` :

```sql
SELECT run_id, event_id, reject_reason
FROM dora.audit_rejects
WHERE request_id = 'req-20260228-00000006';
```

`request_id` n'est pas forcément unique : ici la requête renvoie 2 lignes, celle sans `event_id` (`MISSING_REQUIRED`)
et `test-retry-negatif`, construite à partir de la même ligne d'origine. Comparer les autres colonnes pour trouver la bonne.

Et pour une ligne corrompue, chercher dans le texte brut :

```sql
SELECT run_id, reject_reason, `_corrupt_record`
FROM dora.audit_rejects
WHERE `_corrupt_record` LIKE '%test-ligne-coupee%';
```

**2. Doublon : la ligne est à la fois dans les rejets et dans `logs_enriched`.**
C'est normal : une seule copie est gardée. Exemple avec `a30b8fb5-42a1-4b54-80a2-16904b661ffe`, un vrai événement du 28/02
recopié dans le jeu de test :

| | `source` | `event_ts` | résultat |
|---|---|---|---|
| `logs_enriched` | `application_logs` | 2026-02-28 06:47:35 | gardée |
| `audit_rejects` | `quality_samples` | 2026-02-28 06:47:35 | `DUPLICATE_EVENT` |

Même heure, donc c'est la source qui départage : le jeu fourni passe avant le jeu de test.

**3. Ni dans les rejets, ni dans `logs_enriched`.** La ligne n'a pas été lue par le run. Vérifier :

- la période du run : `start_date` et `end_date` dans `args` du résumé. Un run sur un seul jour ne lit qu'un dossier ;
- `with_quality_samples` dans le résumé, si la ligne vient du jeu de test ;
- que la ligne est bien dans le fichier brut du bon jour :

```bash
hdfs dfs -cat /user/hadoop/datalake/raw/application_logs/year=2026/month=02/day=28/application_logs.csv | grep a30b8fb5
```

- que la partition existe dans Hive : `./scripts/check_hive_partitions.sh` (sinon relancer `99_repair_partitions.sql`).

**4. La ligne est dans `logs_enriched` mais pas dans un KPI attendu.** Ce n'est pas un rejet : regarder les alertes.
Une ligne `TEAM_MISMATCH` est comptée sous la mauvaise équipe (section 3).

## 8. Limites

- Les alertes sont seulement comptées, pas écrites ligne par ligne : on sait combien de lignes ont `ERROR_WITHOUT_CODE`,
  mais pour les retrouver il faut refaire le filtre sur `logs_enriched`.
- Le dédoublonnage se fait à l'intérieur d'un run. Deux runs sur des périodes qui se chevauchent ne créent pas de doublon
  (les partitions `event_date` sont réécrites), mais un même `event_id` présent sur deux jours différents dans `raw`
  ne serait détecté que si les deux jours sont dans le même run.
- `audit/rejects` et `audit/runs` gardent tous les runs : rien ne les nettoie, à purger à la main sur le cluster.
