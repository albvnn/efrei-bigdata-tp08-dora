#!/bin/bash
# depose le datalake fourni dans HDFS, dans $ROOT (/user/<id>/datalake)
#  - raw et reference : copies tels quels, meme arborescence
#  - processed et audit : crees vides, remplis ensuite par spark
# on peut le relancer : si raw est deja complet dans HDFS on n'y touche pas
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

if [ ! -d "$LOCAL_DATALAKE/raw/application_logs" ]; then
  "$PROJECT_DIR/scripts/get_datalake.sh"
fi

echo "cible HDFS : $ROOT"
hdfs dfs -mkdir -p "$ROOT/raw" "$ROOT/reference" "$ROOT/processed" "$ROOT/audit"

# raw : on compare le nombre de fichiers local / HDFS
nb_local=$(find "$LOCAL_DATALAKE/raw/application_logs" -name '*.csv' | wc -l | tr -d ' ')
nb_hdfs=0
if hdfs dfs -test -d "$ROOT/raw/application_logs"; then
  nb_hdfs=$(hdfs dfs -count "$ROOT/raw/application_logs" | awk '{print $2}')
fi

if [ "$nb_hdfs" -eq "$nb_local" ]; then
  echo "raw deja charge ($nb_hdfs fichiers), rien a faire"
else
  echo "copie des logs bruts ($nb_local fichiers)..."
  hdfs dfs -put -f "$LOCAL_DATALAKE/raw/application_logs" "$ROOT/raw/"
fi

# referentiels : petits fichiers, on les recopie a chaque fois
echo "copie des referentiels..."
hdfs dfs -put -f "$LOCAL_DATALAKE/reference/"* "$ROOT/reference/"

# lignes invalides pour tester les regles de qualite (lues seulement avec --with-quality-samples)
# dans un dossier a part : on ne modifie pas les donnees fournies dans raw/application_logs
echo "copie des lignes de test qualite..."
SAMPLES_DIR="$ROOT/raw/quality_samples/year=2026/month=02/day=28"
hdfs dfs -mkdir -p "$SAMPLES_DIR"
hdfs dfs -put -f "$PROJECT_DIR/tests/quality_samples/application_logs_bad.csv" "$SAMPLES_DIR/"

echo
hdfs dfs -count -v -h "$ROOT/raw" "$ROOT/reference" "$ROOT/processed" "$ROOT/audit"

nb_jours=$(hdfs dfs -ls -d "$ROOT/raw/application_logs/*/*/*" | grep -c "day=")
echo
echo "$nb_jours partitions jour dans raw/application_logs"
