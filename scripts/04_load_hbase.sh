#!/bin/bash
# charge dans HBase les TSV prepares par spark (spark/dora/hbase_export.py -> processed/hbase_export/<table>/)
#  1. cree le namespace et les tables manquantes (hbase/01_create_tables.hbase, relancable)
#  2. vide incidents, app_events, requests, sla_recent avec truncate_preserve (garde les pre-splits)
#     app_status n'est PAS vide : chaque run ajoute une version (VERSIONS => 5), c'est l'historique
#  3. ImportTsv par table (job MapReduce : YARN doit tourner, verifie par 00_check_env.sh)
#  4. count de chaque table
# lancement : ./scripts/04_load_hbase.sh
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

EXPORT="$ROOT/processed/hbase_export"

# colonnes de chaque table, dans l'ordre exact des TSV (HBASE_COLUMNS dans spark/dora/hbase_export.py)
# la premiere colonne du TSV est toujours la rowkey
declare -A FAMILLE=(
  [incidents]=i
  [app_status]=s
  [app_events]=e
  [requests]=r
  [sla_recent]=m
)
declare -A COLONNES=(
  [incidents]="app_id team_id start_ts end_ts duration_h detection nb_events error_rate p95_rt sla_ms top_error_code top_dependency build_version deployment_id priority hdfs_path"
  [app_status]="last_event_ts last_severity last_status_code last_build_version kpi_date nb_events error_rate p95_rt sla_breach_rate availability availability_ok run_id hive_partition"
  [app_events]="event_ts severity status_code response_time_ms sla_ms is_sla_breach error_code dependency endpoint request_id build_version hdfs_path"
  [requests]="event_id event_ts app_id endpoint status_code response_time_ms severity error_code trace_id hdfs_path"
  [sla_recent]="hour_ts app_id team_id nb_events nb_sla_breach sla_breach_rate p95_rt sla_ms hive_partition"
)
TABLES=(incidents app_status app_events requests sla_recent)
A_VIDER=(incidents app_events requests sla_recent)

etape() { echo; echo "== $(date +%H:%M:%S) $*"; }

etape "creation des tables manquantes"
hbase shell -n "$PROJECT_DIR/hbase/01_create_tables.hbase"

# garde-fou : le nombre de champs du TSV doit correspondre a la liste de colonnes ci-dessus
etape "verification des exports spark"
for table in "${TABLES[@]}"; do
  dossier="$EXPORT/$table"
  if ! hdfs dfs -test -d "$dossier"; then
    echo "export absent : $dossier (lancer 02_run_spark.sh sans --skip-hbase-export)"
    exit 1
  fi
  attendu=$(( $(wc -w <<< "${COLONNES[$table]}") + 1 ))
  premiere=$(hdfs dfs -cat "$dossier/part-*" 2>/dev/null | head -1 || true)
  if [ -n "$premiere" ]; then
    trouve=$(awk -F'\t' '{print NF}' <<< "$premiere")
    if [ "$trouve" -ne "$attendu" ]; then
      echo "$table : $trouve champs dans le TSV, $attendu attendus -> colonnes a mettre a jour ici"
      exit 1
    fi
  fi
  echo "$table : OK ($attendu champs)"
done

etape "vidage des tables recalculees a chaque run (truncate_preserve)"
{
  for table in "${A_VIDER[@]}"; do
    echo "truncate_preserve 'dora:$table'"
  done
  echo "exit"
} | hbase shell -n

for table in "${TABLES[@]}"; do
  f=${FAMILLE[$table]}
  colonnes="HBASE_ROW_KEY"
  for c in ${COLONNES[$table]}; do
    colonnes="$colonnes,$f:$c"
  done
  etape "import dora:$table"
  # separateur : tabulation, celui par defaut d'ImportTsv (comme les TSV ecrits par spark)
  # skip.empty.columns : un champ vide (null cote spark) ne cree pas de cellule vide
  hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
    -Dimporttsv.columns="$colonnes" \
    -Dimporttsv.skip.empty.columns=true \
    "dora:$table" "$EXPORT/$table"
done

etape "nombre de lignes par table"
{
  for table in "${TABLES[@]}"; do
    echo "count 'dora:$table', INTERVAL => 100000"
  done
  echo "exit"
} | hbase shell -n
