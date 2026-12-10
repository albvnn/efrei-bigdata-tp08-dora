#!/bin/bash
# relance toute la chaine dans l'ordre :
#   00 check env -> 01 hdfs -> 02 spark -> 03 hive -> 04 hbase -> controle des partitions
# s'arrete a la premiere etape en erreur et dit laquelle
#
# les arguments sont passes au pipeline spark (comme 02_run_spark.sh), ex :
#   ./scripts/run_all.sh
#   ./scripts/run_all.sh --start-date 2026-01-15 --end-date 2026-01-15
#   ./scripts/run_all.sh --with-quality-samples
# avec --skip-hbase-export, spark ne prepare pas les TSV et l'etape hbase est sautee
# log complet dans logs/run_all_<run_id>.log (le log spark seul reste dans logs/spark_<run_id>.log)
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"
SCRIPTS="$PROJECT_DIR/scripts"

# meme run_id pour toute la chaine : on le retrouve dans les logs et dans audit/runs
RUN_ID=""
SKIP_HBASE=0
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  case "${args[$i]}" in
    --run-id) RUN_ID=${args[$((i + 1))]:-} ;;
    --skip-hbase-export) SKIP_HBASE=1 ;;
  esac
done
if [ -z "$RUN_ID" ]; then
  RUN_ID=$(date +%Y%m%d_%H%M%S)
  args+=(--run-id "$RUN_ID")
fi

mkdir -p "$PROJECT_DIR/logs"
LOG="$PROJECT_DIR/logs/run_all_$RUN_ID.log"
exec > >(tee -a "$LOG") 2>&1

debut_total=$(date +%s)
resume=()

etape() {
  local nom=$1
  shift
  echo
  echo "=================================================="
  echo "== $(date +%H:%M:%S) $nom"
  echo "=================================================="
  local debut=$(date +%s)
  if ! "$@"; then
    echo
    echo "ECHEC a l'etape : $nom (voir $LOG)"
    exit 1
  fi
  local duree=$(( $(date +%s) - debut ))
  resume+=("$(printf '%-28s %5ss' "$nom" "$duree")")
}

echo "run_all $RUN_ID : ROOT=$ROOT, SPARK_MASTER=$SPARK_MASTER"
echo "arguments spark : ${args[*]}"

etape "verification des services" "$SCRIPTS/00_check_env.sh"
etape "chargement hdfs"           "$SCRIPTS/01_load_hdfs.sh"
etape "pipeline spark"            "$SCRIPTS/02_run_spark.sh" "${args[@]}"
# apres spark : le msck repair de 99_repair_partitions.sql voit les nouvelles partitions
etape "tables hive"               "$SCRIPTS/03_create_hive.sh"
if [ "$SKIP_HBASE" -eq 0 ]; then
  etape "chargement hbase"        "$SCRIPTS/04_load_hbase.sh"
else
  echo
  echo "== chargement hbase saute (--skip-hbase-export)"
fi
etape "controle partitions hive"  "$SCRIPTS/check_hive_partitions.sh"

echo
echo "=================================================="
echo "run $RUN_ID termine en $(( $(date +%s) - debut_total ))s"
for ligne in "${resume[@]}"; do
  echo "  $ligne"
done
echo "audit du run : $ROOT/audit/runs/run_id=$RUN_ID/_resume.json"
echo "log : $LOG"
