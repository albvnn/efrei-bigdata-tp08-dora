#!/bin/bash
# controle que les partitions declarees dans Hive correspondent aux dossiers presents dans HDFS
# pour chaque couple (table hive, dossier hdfs) de la liste TABLES :
#   - SHOW PARTITIONS <table> (beeline, sortie brute)
#   - liste des dossiers de partition dans HDFS (ex year=2026/month=01/day=15)
#   - diff des deux listes
# rapport ecrit dans $ROOT/audit/hive_checks/, code retour 1 si au moins un ecart
#
# un ecart veut dire en general que MSCK REPAIR n'a pas ete relance (hive/99_repair_partitions.sql)
# lancement : ./scripts/check_hive_partitions.sh
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

# couples "table hive|dossier sous \$ROOT" : ajouter ici chaque nouvelle table partitionnee
TABLES=(
  "dora.logs_raw|raw/application_logs"
  "dora.logs_enriched|processed/logs_enriched"
  "dora.kpi_app_daily|processed/kpi_app_daily"
  "dora.kpi_team_daily|processed/kpi_team_daily"
  "dora.incidents|processed/incidents"
  "dora.audit_rejects|audit/rejects"
  "dora.audit_runs|audit/runs"
)

CHECK_ID=$(date +%Y%m%d_%H%M%S)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
RAPPORT="$TMP/check_$CHECK_ID.txt"

# dossiers de partition d'une table dans HDFS, en chemin relatif (meme format que SHOW PARTITIONS)
# on ne garde que les dossiers dont chaque niveau est col=valeur, a la profondeur attendue
# (ignore _temporary, _SUCCESS, et les niveaux intermediaires comme year=2026 seul)
partitions_hdfs() {
  local dossier=$1 profondeur=$2
  hdfs dfs -ls -R "$dossier" 2>/dev/null \
    | awk '$1 ~ /^d/ {print $NF}' \
    | sed "s#^.*$dossier/##" \
    | awk -F/ -v p="$profondeur" '
        NF != p { next }
        { for (i = 1; i <= NF; i++) if ($i !~ /^[^_][^=]*=/) next; print }' \
    | sort
}

echo "controle des partitions Hive / HDFS ($CHECK_ID)" | tee "$RAPPORT"
nb_ecarts=0

for couple in "${TABLES[@]}"; do
  table=${couple%%|*}
  dossier="$ROOT/${couple#*|}"
  echo | tee -a "$RAPPORT"
  echo "== $table <-> $dossier" | tee -a "$RAPPORT"

  if ! hdfs dfs -test -d "$dossier"; then
    echo "ECART : dossier absent dans HDFS" | tee -a "$RAPPORT"
    nb_ecarts=$((nb_ecarts + 1))
    continue
  fi

  # sortie brute : une partition par ligne, sans en-tete ni bordure
  beeline -u "$BEELINE_URL" -n "$HDFS_USER" --silent=true --outputformat=tsv2 --showHeader=false \
    -e "SHOW PARTITIONS $table;" 2>/dev/null | sed '/^$/d' | sort > "$TMP/hive.txt"

  # nombre de niveaux de partition : lu dans Hive, ou dans HDFS si Hive n'en connait aucune
  if [ -s "$TMP/hive.txt" ]; then
    profondeur=$(head -1 "$TMP/hive.txt" | awk -F/ '{print NF}')
  else
    profondeur=$(hdfs dfs -ls -R "$dossier" | awk '$1 ~ /^d/ {print $NF}' | sed "s#^.*$dossier/##" \
      | awk -F/ '$NF ~ /=/ {print NF}' | sort -n | tail -1)
    profondeur=${profondeur:-1}
  fi
  partitions_hdfs "$dossier" "$profondeur" > "$TMP/hdfs.txt"

  nb_hive=$(wc -l < "$TMP/hive.txt" | tr -d ' ')
  nb_hdfs=$(wc -l < "$TMP/hdfs.txt" | tr -d ' ')
  echo "hive : $nb_hive partitions, hdfs : $nb_hdfs dossiers" | tee -a "$RAPPORT"

  # < : declaree dans Hive mais dossier absent, > : dossier HDFS non declare dans Hive
  if diff "$TMP/hive.txt" "$TMP/hdfs.txt" > "$TMP/diff.txt"; then
    echo "OK" | tee -a "$RAPPORT"
  else
    echo "ECART (< seulement dans hive, > seulement dans hdfs) :" | tee -a "$RAPPORT"
    grep '^[<>]' "$TMP/diff.txt" | tee -a "$RAPPORT"
    echo "-> relancer hive/99_repair_partitions.sql" | tee -a "$RAPPORT"
    nb_ecarts=$((nb_ecarts + 1))
  fi
done

echo | tee -a "$RAPPORT"
if [ "$nb_ecarts" -eq 0 ]; then
  echo "resultat : OK, toutes les tables sont synchronisees" | tee -a "$RAPPORT"
else
  echo "resultat : $nb_ecarts table(s) en ecart" | tee -a "$RAPPORT"
fi

# trace du controle dans la zone audit
hdfs dfs -mkdir -p "$ROOT/audit/hive_checks"
hdfs dfs -put -f "$RAPPORT" "$ROOT/audit/hive_checks/"
echo "rapport : $ROOT/audit/hive_checks/$(basename "$RAPPORT")"

[ "$nb_ecarts" -eq 0 ]
