# point d'entree du pipeline spark, lance par scripts/02_run_spark.sh
# ex : spark-submit --py-files dora.zip spark/dora_pipeline.py --root /user/hadoop/datalake --start-date 2026-01-01

import argparse
from datetime import date, datetime

from pyspark.sql import functions as F

from dora.config import Paths
from dora.io import read_logs, read_refs
from dora.schemas import CORRUPT_COL
from dora.session import build_spark


def date_iso(texte):
    # verifie le format tout de suite plutot que d'avoir 0 ligne sans comprendre pourquoi
    try:
        date.fromisoformat(texte)
    except ValueError:
        raise argparse.ArgumentTypeError(f"date invalide : {texte} (format attendu yyyy-MM-dd)")
    return texte


def parse_args():
    parser = argparse.ArgumentParser(description="pipeline dora : logs bruts -> processed + audit")
    parser.add_argument("--root", required=True, help="racine du datalake sur hdfs")
    parser.add_argument("--start-date", type=date_iso, default=None, help="premier jour traite (yyyy-MM-dd)")
    parser.add_argument("--end-date", type=date_iso, default=None, help="dernier jour traite (yyyy-MM-dd)")
    parser.add_argument("--run-id", default=None, help="identifiant du run, par defaut date et heure du lancement")
    parser.add_argument("--with-quality-samples", action="store_true", help="ajoute les lignes invalides de test")
    parser.add_argument("--skip-hbase-export", action="store_true", help="ne prepare pas les fichiers pour hbase")
    args = parser.parse_args()

    if args.start_date and args.end_date and args.start_date > args.end_date:
        parser.error("--start-date doit etre avant --end-date")
    if args.run_id is None:
        args.run_id = datetime.now().strftime("%Y%m%d_%H%M%S")
    return args


def main():
    args = parse_args()
    paths = Paths(args.root)
    spark = build_spark(f"dora_pipeline_{args.run_id}")

    print(f"run {args.run_id} : {args.root} du {args.start_date or 'debut'} au {args.end_date or 'fin'}")

    logs = read_logs(spark, paths, args.start_date, args.end_date, args.with_quality_samples)
    refs = read_refs(spark, paths)

    nb_logs = logs.count()
    nb_jours = logs.select("year", "month", "day").distinct().count()
    nb_corrompues = logs.filter(F.col(CORRUPT_COL).isNotNull()).count()
    print(f"logs : {nb_logs} lignes sur {nb_jours} jours, {nb_corrompues} illisibles")
    for nom, df in refs.items():
        print(f"{nom} : {df.count()} lignes")

    # la suite (qualite, enrichissement, kpis...) arrive dans les prochains commits
    spark.stop()


if __name__ == "__main__":
    main()
