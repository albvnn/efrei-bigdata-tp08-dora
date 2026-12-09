#!/bin/bash
# lance le pipeline spark (spark/dora_pipeline.py) avec spark-submit
# les arguments sont passes tels quels au pipeline, ex :
#   ./scripts/02_run_spark.sh
#   ./scripts/02_run_spark.sh --start-date 2026-01-15 --end-date 2026-01-15
#   ./scripts/02_run_spark.sh --with-quality-samples --run-id test_qualite
# log complet dans logs/spark_<run_id>.log
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

# 512m par defaut dans le conteneur : pas assez pour garder les 900 000 lignes en cache (OOM en local[*])
SPARK_DRIVER_MEMORY=${SPARK_DRIVER_MEMORY:-2g}

# on reprend le --run-id s'il est donne, sinon on en cree un pour nommer le log
RUN_ID=""
args=("$@")
for ((i = 0; i < ${#args[@]}; i++)); do
  if [ "${args[$i]}" = "--run-id" ] && [ $((i + 1)) -lt ${#args[@]} ]; then
    RUN_ID=${args[$((i + 1))]}
  fi
done
if [ -z "$RUN_ID" ]; then
  RUN_ID=$(date +%Y%m%d_%H%M%S)
  args+=(--run-id "$RUN_ID")
fi

# le package dora est envoye aux executeurs dans un zip (--py-files)
# dora/ doit etre a la racine du zip sinon "import dora" echoue
# python3 -m zipfile car zip n'est pas installe dans le conteneur
(cd "$PROJECT_DIR/spark" && python3 -m zipfile -c "$PROJECT_DIR/dora.zip" dora)

mkdir -p "$PROJECT_DIR/logs"
LOG="$PROJECT_DIR/logs/spark_$RUN_ID.log"

echo "run $RUN_ID : master=$SPARK_MASTER root=$ROOT"
echo "log : $LOG"

# pipefail : si spark-submit echoue, le script echoue aussi malgre le tee
spark-submit \
  --master "$SPARK_MASTER" \
  --driver-memory "$SPARK_DRIVER_MEMORY" \
  --py-files "$PROJECT_DIR/dora.zip" \
  "$PROJECT_DIR/spark/dora_pipeline.py" \
  --root "$ROOT" "${args[@]}" 2>&1 | tee "$LOG"
