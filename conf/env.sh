#!/bin/bash
# variables communes, a sourcer depuis les scripts : source conf/env.sh
# sur le cluster on peut tout surcharger, ex : HDFS_USER=monlogin SPARK_MASTER=yarn ./scripts/run_all.sh

PROJECT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)

HDFS_USER=${HDFS_USER:-$(whoami)}
ROOT=${ROOT:-/user/$HDFS_USER/datalake}
LOCAL_DATALAKE=${LOCAL_DATALAKE:-$PROJECT_DIR/datalake}
BEELINE_URL=${BEELINE_URL:-"jdbc:hive2://localhost:10000/default;auth=noSasl"}
SPARK_MASTER=${SPARK_MASTER:-local[*]}

export PROJECT_DIR HDFS_USER ROOT LOCAL_DATALAKE BEELINE_URL SPARK_MASTER
