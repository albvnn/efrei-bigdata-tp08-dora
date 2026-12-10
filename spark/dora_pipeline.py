# point d'entree du pipeline spark, lance par scripts/02_run_spark.sh
# ex : spark-submit --py-files dora.zip spark/dora_pipeline.py --root /user/hadoop/datalake --start-date 2026-01-01

import argparse
from datetime import date, datetime

from pyspark.sql import functions as F

from dora.audit import RunAudit
from dora.config import Paths
from dora.dora_metrics import dora_metrics, impact_deploiements, par_strategie, write_dora
from dora.enrich import enrich
from dora.hbase_export import export_for_hbase
from dora.incidents import detect_incidents, write_incidents
from dora.io import read_logs, read_refs
from dora.kpis import kpi_app_daily, kpi_team_daily, write_kpi
from dora.quality import apply_quality, compter_motifs, write_rejects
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
    audit = RunAudit(args.run_id, args)
    spark = None
    # try/finally : le resume du run est ecrit dans audit/runs meme si une etape plante
    try:
        spark = build_spark(f"dora_pipeline_{args.run_id}")
        audit.start(spark)
        run(spark, args, paths, audit)
        audit.success()
    except Exception as e:
        audit.failed(e)
        raise
    finally:
        audit.write(spark, paths)
        if spark is not None:
            spark.stop()


def run(spark, args, paths, audit):
    print(f"run {args.run_id} : {args.root} du {args.start_date or 'debut'} au {args.end_date or 'fin'}")

    logs = read_logs(spark, paths, args.start_date, args.end_date, args.with_quality_samples)
    refs = read_refs(spark, paths)

    nb_logs = logs.count()
    audit.count("rows_read", nb_logs)
    nb_jours = logs.select("year", "month", "day").distinct().count()
    nb_corrompues = logs.filter(F.col(CORRUPT_COL).isNotNull()).count()
    print(f"logs : {nb_logs} lignes sur {nb_jours} jours, {nb_corrompues} illisibles")
    for nom, df in refs.items():
        print(f"{nom} : {df.count()} lignes")

    # qualite : les lignes rejetees partent dans audit/rejects avec leur motif, le reste continue
    valid, rejects, alerts = apply_quality(logs, refs, args.run_id)
    nb_valid = valid.count()
    write_rejects(rejects, paths, args.run_id)
    nb_rejects = rejects.count()
    print(f"qualite : {nb_valid} valides, {nb_rejects} rejetees -> {paths.rejects(args.run_id)}")
    audit.count("rows_valid", nb_valid)
    audit.count("rows_rejected", nb_rejects)
    audit.quality(compter_motifs(rejects), alerts)
    audit.output(spark, "rejects", paths.rejects(args.run_id), nb_rejects)
    if nb_valid + nb_rejects != nb_logs:
        raise RuntimeError(f"valides + rejetees = {nb_valid + nb_rejects}, attendu {nb_logs}")

    # les lignes controlees sont en cache dans apply_quality, plus besoin du brut
    logs.unpersist()

    # cache : enriched est relu par les kpis, les incidents et l'export hbase
    enriched = enrich(valid, refs).cache()
    nb_enriched = enriched.count()
    audit.count("rows_enriched", nb_enriched)
    print(f"logs enrichis : {nb_enriched} lignes (valides en entree : {nb_valid})")
    if nb_enriched != nb_valid:
        raise RuntimeError("les jointures ont change le nombre de lignes, cle de referentiel en double ?")

    ecrire_logs_enrichis(enriched, paths)
    audit.output(spark, "logs_enriched", paths.logs_enriched, nb_enriched)

    # kpis : quelques milliers de lignes, cache pour ne pas refaire l'agregation entre l'ecriture et le count
    kpi_app = kpi_app_daily(enriched).cache()
    write_kpi(kpi_app, paths.kpi_app_daily)
    nb_kpi_app = kpi_app.count()
    print(f"kpi_app_daily : {nb_kpi_app} lignes -> {paths.kpi_app_daily}")
    audit.output(spark, "kpi_app_daily", paths.kpi_app_daily, nb_kpi_app)

    kpi_team = kpi_team_daily(enriched, refs).cache()
    write_kpi(kpi_team, paths.kpi_team_daily)
    nb_kpi_team = kpi_team.count()
    print(f"kpi_team_daily : {nb_kpi_team} lignes -> {paths.kpi_team_daily}")
    audit.output(spark, "kpi_team_daily", paths.kpi_team_daily, nb_kpi_team)

    # incidents : cache car relus par les metriques dora et l'export hbase
    incidents = detect_incidents(enriched, paths).cache()
    write_incidents(incidents, paths)
    nb_incidents = incidents.count()
    print(f"incidents : {nb_incidents} -> {paths.incidents}")
    audit.output(spark, "incidents", paths.incidents, nb_incidents)
    for ligne in incidents.groupBy("detection", "priority").count().orderBy("detection", "priority").collect():
        print(f"  {ligne['detection']} {ligne['priority']} : {ligne['count']}")

    # fichiers TSV pour hbase (charges ensuite par scripts/04_load_hbase.sh) : seulement les acces rapides,
    # pas une copie des logs. --skip-hbase-export pour un run de test sans hbase
    if args.skip_hbase_export:
        print("export hbase : ignore (--skip-hbase-export)")
    else:
        for table, nb in export_for_hbase(enriched, incidents, kpi_app, paths, args.run_id).items():
            audit.output(spark, f"hbase_{table}", paths.hbase_export(table), nb)

    # metriques dora : par application, et le detail par deploiement pour comparer les strategies
    deploiements = impact_deploiements(enriched, incidents, refs).cache()
    dora = dora_metrics(enriched, incidents, refs, deploiements).cache()
    write_dora(dora, deploiements, paths)
    nb_dora, nb_deploiements = dora.count(), deploiements.count()
    print(f"dora_metrics : {nb_dora} applis -> {paths.dora_metrics}")
    print(f"dora_deployments : {nb_deploiements} deploiements -> {paths.dora_deployments}")
    audit.output(spark, "dora_metrics", paths.dora_metrics, nb_dora)
    audit.output(spark, "dora_deployments", paths.dora_deployments, nb_deploiements)
    for ligne in par_strategie(deploiements).collect():
        print(
            f"  {ligne['strategy']} : {ligne['nb_deployments']} deploiements, "
            f"echec {ligne['change_failure_rate']:.0%}, "
            f"5xx avant {ligne['error_rate_before']:.2%} / apres {ligne['error_rate_after']:.2%}"
        )


def ecrire_logs_enrichis(enriched, paths):
    # repartition sur event_date : chaque jour est dans une seule tache, donc 1 fichier par dossier
    # (sans ca chaque tache ecrit un petit fichier dans chaque jour qu'elle contient)
    # tri par app_id puis event_ts : les stats min/max du parquet permettent de sauter des pages
    # sur un filtre app_id, et les fenetres par app (incidents) lisent deja dans l'ordre
    # overwrite + partitionOverwriteMode dynamic (session.py) : seuls les jours du run sont remplaces
    (
        enriched.repartition("event_date")
        .sortWithinPartitions("app_id", "event_ts")
        .write.mode("overwrite")
        .partitionBy("event_date")
        .parquet(paths.logs_enriched)
    )
    print(f"ecrit dans {paths.logs_enriched}")


if __name__ == "__main__":
    main()
