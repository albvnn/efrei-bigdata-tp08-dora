#!/bin/bash
# cree la base dora et toutes les tables externes, puis repare les partitions
# execute les fichiers hive/NN_*.sql dans l'ordre des numeros (01, 02, ... 99)
# les requetes de hive/queries/ ne sont pas lancees ici
# relancable : tout est en IF NOT EXISTS, et MSCK REPAIR remet les partitions a jour
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

HIVE_DIR="$PROJECT_DIR/hive"

# le glob est deja trie par ordre alphabetique, donc par numero
shopt -s nullglob
fichiers=("$HIVE_DIR"/[0-9][0-9]_*.sql)
if [ ${#fichiers[@]} -eq 0 ]; then
  echo "aucun fichier sql dans $HIVE_DIR"
  exit 1
fi

echo "hive : $BEELINE_URL (ROOT=$ROOT)"
for f in "${fichiers[@]}"; do
  echo
  echo "== $(basename "$f")"
  # --hivevar ROOT : remplace ${hivevar:ROOT} dans les LOCATION des tables
  beeline -u "$BEELINE_URL" -n "$HDFS_USER" \
    --silent=true --showHeader=true --outputformat=table \
    --hivevar ROOT="$ROOT" \
    -f "$f"
done

echo
echo "tables de la base dora :"
beeline -u "$BEELINE_URL" -n "$HDFS_USER" --silent=true --outputformat=tsv2 --showHeader=false \
  -e "SHOW TABLES IN dora;"
