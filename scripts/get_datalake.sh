#!/bin/bash
# recupere le dossier datalake/ fourni par le prof (depot elomedah/big-data)
# il n'est pas versionne chez nous : 293 Mo de csv
# a lancer sur la machine hote (git n'est pas installe dans le conteneur tp-hadoop)
set -euo pipefail
source "$(dirname "$0")/../conf/env.sh"

if [ -d "$LOCAL_DATALAKE/raw/application_logs" ]; then
  echo "datalake deja present : $LOCAL_DATALAKE"
  exit 0
fi

if ! command -v git >/dev/null 2>&1; then
  echo "git n'est pas installe ici."
  echo "lancer ce script sur la machine hote, puis copier le dossier datalake/ dans le projet"
  exit 1
fi

REPO_PROF=https://github.com/elomedah/big-data.git
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

echo "telechargement du datalake depuis $REPO_PROF (sparse checkout)..."
git clone -q --depth 1 --filter=blob:none --sparse "$REPO_PROF" "$TMP/big-data"
git -C "$TMP/big-data" sparse-checkout set tp/08-dora-industrialisation/datalake
mv "$TMP/big-data/tp/08-dora-industrialisation/datalake" "$LOCAL_DATALAKE"

echo "ok : $LOCAL_DATALAKE ($(find "$LOCAL_DATALAKE" -name '*.csv' | wc -l | tr -d ' ') fichiers csv)"
