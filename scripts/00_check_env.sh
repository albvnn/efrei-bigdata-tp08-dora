#!/bin/bash
# verifie que les services repondent avant de lancer la chaine
source "$(dirname "$0")/../conf/env.sh"

erreur=0

check() {
  local nom=$1
  shift
  if "$@" >/dev/null 2>&1; then
    echo "[ok]     $nom"
  else
    echo "[erreur] $nom"
    erreur=1
  fi
}

check "hdfs"  hdfs dfs -ls /
check "yarn"  bash -c "yarn node -list 2>/dev/null | grep -q RUNNING"
check "spark" spark-submit --version
check "hive"  beeline -u "$BEELINE_URL" -n "$HDFS_USER" -e "show databases;"
check "hbase" bash -c "echo status | hbase shell -n"

if [ $erreur -ne 0 ]; then
  echo "un service ne repond pas : verifier le conteneur (docker ps, healthcheck) ou le cluster"
  exit 1
fi
echo "environnement ok (ROOT=$ROOT, SPARK_MASTER=$SPARK_MASTER)"
