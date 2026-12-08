# Partitionnement, format et performance

Ce document explique comment les données sont rangées dans HDFS à chaque zone, et pourquoi.
L'idée générale : partitionner sur la colonne qu'on filtre le plus (la date), sans multiplier les petits fichiers.

## 1. Rappel des volumes

| | Docker | Cluster |
|---|---|---|
| Période | 90 jours (01/12/2025 → 28/02/2026) | au moins 30 jours |
| Événements par jour | 10 000 | au moins 50 000 |
| Total | 900 000 lignes | au moins 1,5 million |
| Taille brute | 293 Mo de CSV, ~3,4 Mo par jour | ~17 Mo de CSV par jour (estimation) |
| Applications / équipes | 12 / 6 | idem |

Un bloc HDFS fait 128 Mo. Même un jour complet du cluster reste bien en dessous :
le vrai risque ici, c'est d'avoir **trop de petits fichiers**, pas des fichiers trop gros.
Chaque fichier coûte de la mémoire au NameNode et une tâche Spark à la lecture.

## 2. Choix par zone

### raw : `year=YYYY/month=MM/day=DD`

On garde l'organisation fournie telle quelle, la zone `raw` n'est jamais réécrite.

- un dossier par jour, un CSV par dossier : 90 fichiers ;
- Hive lit directement ces dossiers avec `PARTITIONED BY (year STRING, month STRING, day STRING)` ;
- un filtre `WHERE year='2026' AND month='01' AND day='15'` ne lit qu'un seul dossier (voir `hive/queries/q05_partition_vs_full_scan.sql`).

Limite : filtrer sur `event_date` (colonne normale du CSV) ne profite pas des partitions, Hive lit alors les 90 dossiers.
C'est justement ce que montre la requête q05.

### processed/logs_enriched : `event_date=YYYY-MM-DD`

C'est la plus grosse sortie (toutes les lignes valides + les colonnes des référentiels).

- **Partition par `event_date`** : presque toutes les analyses filtrent sur une date ou une période. Avec une seule colonne `yyyy-MM-dd`, un filtre comme `event_date BETWEEN '2026-01-01' AND '2026-01-31'` est plus simple à écrire qu'avec `year/month/day`, et le pruning marche pareil.
- **Un fichier par jour** : on fait `repartition("event_date")` avant l'écriture, donc chaque jour est écrit par une seule tâche. Résultat attendu : 90 dossiers, environ 90 fichiers Parquet.
- **Pas de partition par `app_id`** : `event_date` × `app_id` donnerait 90 × 12 = 1 080 dossiers, avec des fichiers d'environ 800 lignes chacun sur Docker. Beaucoup trop de petits fichiers pour un gain faible.
- À la place, on trie dans chaque fichier : `sortWithinPartitions("app_id", "event_ts")`. Les lignes d'une même appli se retrouvent côte à côte, donc les statistiques min/max de Parquet sur `app_id` deviennent utiles et la compression est meilleure.
- Attention, le gain reste limité ici : un fichier d'un jour fait quelques Mo, donc un seul row group (128 Mo par défaut). On ne saute pas de row group, seulement des pages (index de colonnes Parquet, lu par Spark 3.5). Le vrai accès par appli passe par les tables KPI et HBase (section 3).

Écriture prévue :

```python
(enriched
    .repartition("event_date")
    .sortWithinPartitions("app_id", "event_ts")
    .write.mode("overwrite")
    .partitionBy("event_date")
    .parquet(paths.logs_enriched))
```

### processed/kpi_app_daily, kpi_team_daily, incidents : `event_month=YYYY-MM`

Ce sont des tables agrégées, donc toutes petites :

- `kpi_app_daily` : 90 jours × 12 applis = 1 080 lignes ;
- `kpi_team_daily` : 90 × 6 = 540 lignes ;
- `incidents` : quelques dizaines à quelques centaines de lignes.

Partitionner par jour donnerait 90 fichiers de quelques Ko chacun. On partitionne donc par **mois** (3 dossiers sur Docker),
avec `coalesce(1)` par mois : un seul fichier par partition. On garde quand même un filtre par période efficace.

### processed/dora_metrics : pas de partition

Une ligne par application (12 lignes). Un seul fichier, aucun intérêt à partitionner.

### processed/hbase_export/\<table\> : pas de partition

Fichiers TSV intermédiaires, lus une fois par ImportTsv puis remplacés au run suivant.

### audit : `run_id=YYYYMMDD_HHMMSS`

- `audit/rejects/run_id=…` : les lignes rejetées d'une exécution ;
- `audit/runs/run_id=…` : le résumé d'exécution.

On partitionne par `run_id` pour **garder l'historique** : un nouveau run ajoute un dossier sans toucher aux anciens.
On peut donc comparer deux exécutions, ou retrouver pourquoi une ligne a été rejetée il y a trois runs.

## 3. Filtrer par application ou par équipe

Le sujet demande de pouvoir filtrer efficacement par date et, quand c'est pertinent, par application ou équipe.
On ne partitionne pas sur ces colonnes (trop de petits fichiers, voir plus haut), mais on a trois leviers :

1. **Tri par `app_id`** dans `logs_enriched` : combiné au filtre sur la date, Parquet peut sauter les pages des autres applis (gain modeste vu la taille des fichiers).
2. **Tables déjà agrégées** : `kpi_app_daily` et `kpi_team_daily` contiennent directement les indicateurs par appli et par équipe. Une question « taux d'erreur de l'équipe Payments en janvier » se fait sur 540 lignes, pas sur 900 000.
3. **HBase** pour les accès ciblés (dernier statut d'une appli, événements récents d'une appli) : voir `docs/hbase_modele.md`.

## 4. Format : Parquet

| Critère | CSV | Parquet | ORC |
|---|---|---|---|
| Stockage | lignes, texte | colonnes, binaire | colonnes, binaire |
| Typage | aucun, tout est relu en texte | schéma stocké dans le fichier | schéma stocké dans le fichier |
| Lecture de quelques colonnes | relit toute la ligne | lit seulement les colonnes demandées | idem |
| Compression | non (ou gzip non découpable) | snappy par défaut | zlib / snappy |
| Spark | supporté | format natif, le plus optimisé | supporté |
| Hive | supporté | `STORED AS PARQUET` | format natif de Hive |

On prend **Parquet en snappy** : c'est le format par défaut de Spark, il est bien lu par Hive avec des tables externes,
et snappy compresse moins que zlib mais décompresse beaucoup plus vite. ORC aurait aussi marché, mais Parquet
évite toute conversion côté Spark, qui fait l'essentiel du travail.

Seule exception : `hbase_export`, en TSV, parce que c'est le format attendu par ImportTsv.

## 5. Performance

Réglages de la session Spark (`spark/dora/session.py`) et choix dans le pipeline :

| Levier | Choix | Pourquoi |
|---|---|---|
| `spark.sql.shuffle.partitions` | 24 sur Docker (200 par défaut), réglable par variable | 200 tâches pour 900 000 lignes, c'est surtout du temps de planification et des fichiers vides |
| AQE (`spark.sql.adaptive.enabled`) | activé | Spark regroupe tout seul les partitions trop petites après un shuffle |
| Broadcast des référentiels | `broadcast()` sur les 6 référentiels | 48 lignes au plus : on les envoie à chaque exécuteur, pas de shuffle sur les logs |
| `cache()` | sur les logs lus et sur `logs_enriched` | `logs_enriched` est réutilisé par les KPIs, les incidents et l'export HBase, on évite de tout recalculer |
| Nombre de fichiers | `repartition("event_date")` pour les logs, `coalesce(1)` pour les petites sorties | 1 fichier par partition au lieu de 24 (un par tâche) |
| `partitionOverwriteMode` | `dynamic` | relancer un seul jour ne supprime que ce jour, pas toute la table |
| Partition pruning | filtres `--start-date` / `--end-date` sur `year/month/day` à la lecture | Spark ne lit que les dossiers concernés (`PartitionFilters` visible dans `explain()`) |

### Nombre de fichiers par sortie

Valeurs attendues sur Docker. Le nombre réel est compté à chaque run par le résumé d'exécution (`audit/runs/`),
on reportera ici les chiffres d'un vrai run.

| Sortie | Partitions | Fichiers attendus | Fichiers mesurés |
|---|---:|---:|---:|
| `logs_enriched` | 90 | ~90 | à compléter |
| `kpi_app_daily` | 3 | 3 | à compléter |
| `kpi_team_daily` | 3 | 3 | à compléter |
| `incidents` | 3 | 3 | à compléter |
| `dora_metrics` | – | 1 | à compléter |
| `audit/rejects` (un run) | 1 | 1 | à compléter |

## 6. Passage au cluster

Rien ne change dans le partitionnement : 50 000 lignes par jour, c'est environ 5 fois plus par fichier,
toujours loin des 128 Mo d'un bloc. On garde donc un fichier par jour.
Seul `spark.sql.shuffle.partitions` peut être augmenté (variable d'environnement) selon le nombre d'exécuteurs YARN.
