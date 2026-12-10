# resume d'execution d'un run du pipeline : ce qui a ete lu, rejete, ecrit, combien de temps
# ecrit meme si le run plante (status FAILED + message d'erreur)
#  - audit/runs/run_id=<id>/            parquet a plat, une ligne (table hive dora.audit_runs)
#  - audit/runs/run_id=<id>/_resume.json meme chose en json lisible
#    le "_" devant le nom : spark et hive ignorent ce fichier quand ils lisent le parquet du dossier

import json
from datetime import datetime

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# colonnes simples pour hive, les details (par motif, par sortie) sont en chaine json
RUNS_SCHEMA = StructType(
    [
        StructField("status", StringType()),
        StructField("error", StringType()),
        StructField("started_at", TimestampType()),
        StructField("ended_at", TimestampType()),
        StructField("duration_s", DoubleType()),
        StructField("start_date", StringType()),
        StructField("end_date", StringType()),
        StructField("with_quality_samples", BooleanType()),
        StructField("spark_app_id", StringType()),
        StructField("master", StringType()),
        StructField("rows_read", LongType()),
        StructField("rows_valid", LongType()),
        StructField("rows_rejected", LongType()),
        StructField("rows_enriched", LongType()),
        StructField("rejects_by_reason", StringType()),
        StructField("alerts_by_type", StringType()),
        StructField("outputs", StringType()),
        StructField("args", StringType()),
    ]
)

COMPTEURS = ["rows_read", "rows_valid", "rows_rejected", "rows_enriched"]


def _fs(spark, chemin):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(chemin)
    return p, p.getFileSystem(spark._jsc.hadoopConfiguration())


def compter_fichiers(spark, chemin):
    """nb de fichiers de donnees et taille totale (octets) sous un dossier hdfs, sans _SUCCESS"""
    p, fs = _fs(spark, chemin)
    if not fs.exists(p):
        return 0, 0
    nb, taille = 0, 0
    fichiers = fs.listFiles(p, True)
    while fichiers.hasNext():
        f = fichiers.next()
        nom = f.getPath().getName()
        if not nom.startswith("_") and not nom.startswith("."):
            nb += 1
            taille += f.getLen()
    return nb, taille


class RunAudit:
    def __init__(self, run_id, args):
        self.run_id = run_id
        self.args = vars(args)
        self.started_at = datetime.now()
        self.ended_at = None
        self.status = "RUNNING"
        self.error = None
        self.spark_app_id = None
        self.master = None
        self.compteurs = {nom: None for nom in COMPTEURS}
        self.rejets = {}
        self.alertes = {}
        self.sorties = []

    def start(self, spark):
        self.spark_app_id = spark.sparkContext.applicationId
        self.master = spark.sparkContext.master

    def count(self, nom, valeur):
        self.compteurs[nom] = int(valeur)

    def quality(self, rejets, alertes):
        self.rejets = dict(rejets)
        self.alertes = dict(alertes)

    def output(self, spark, nom, chemin, nb_lignes):
        # nb de fichiers : pour verifier qu'on n'ecrit pas des centaines de petits fichiers
        nb_fichiers, taille = compter_fichiers(spark, chemin)
        self.sorties.append(
            {"name": nom, "path": chemin, "rows": int(nb_lignes), "files": nb_fichiers, "size_mb": round(taille / 1e6, 2)}
        )

    def success(self):
        self.status = "SUCCESS"

    def failed(self, erreur):
        self.status = "FAILED"
        # les erreurs spark font des centaines de lignes, on garde le debut
        self.error = f"{type(erreur).__name__}: {erreur}"[:2000]

    def _terminer(self):
        self.ended_at = datetime.now()
        return round((self.ended_at - self.started_at).total_seconds(), 1)

    def as_dict(self):
        duree = self._terminer()
        return {
            "run_id": self.run_id,
            "status": self.status,
            "error": self.error,
            "started_at": self.started_at.isoformat(timespec="seconds"),
            "ended_at": self.ended_at.isoformat(timespec="seconds"),
            "duration_s": duree,
            "spark_app_id": self.spark_app_id,
            "master": self.master,
            "args": self.args,
            **self.compteurs,
            "rejects_by_reason": self.rejets,
            "alerts_by_type": self.alertes,
            "outputs": self.sorties,
        }

    def write(self, spark, paths):
        resume = self.as_dict()
        self.afficher(resume)
        if spark is None:
            return
        # pas de raise ici : on est dans le finally du pipeline, il ne faut pas cacher l'erreur d'origine
        try:
            chemin = paths.runs(self.run_id)
            ligne = (
                resume["status"],
                resume["error"],
                self.started_at,
                self.ended_at,
                resume["duration_s"],
                self.args.get("start_date"),
                self.args.get("end_date"),
                bool(self.args.get("with_quality_samples")),
                resume["spark_app_id"],
                resume["master"],
                *[self.compteurs[nom] for nom in COMPTEURS],
                json.dumps(self.rejets),
                json.dumps(self.alertes),
                json.dumps(self.sorties),
                json.dumps(self.args),
            )
            spark.createDataFrame([ligne], RUNS_SCHEMA).coalesce(1).write.mode("overwrite").parquet(chemin)

            p, fs = _fs(spark, chemin + "/_resume.json")
            sortie = fs.create(p, True)
            sortie.write(bytearray(json.dumps(resume, indent=2).encode("utf-8")))
            sortie.close()
            print(f"resume ecrit dans {chemin}")
        except Exception as e:
            print(f"impossible d'ecrire le resume du run : {e}")

    @staticmethod
    def afficher(resume):
        print()
        print(f"===== run {resume['run_id']} : {resume['status']} en {resume['duration_s']} s =====")
        if resume["error"]:
            print(f"erreur : {resume['error'].splitlines()[0]}")
        for nom in COMPTEURS:
            if resume[nom] is not None:
                print(f"{nom:<15} {resume[nom]:>10}")
        for motif, nb in resume["rejects_by_reason"].items():
            if nb:
                print(f"  rejet  {motif:<20} {nb:>8}")
        for alerte, nb in resume["alerts_by_type"].items():
            print(f"  alerte {alerte:<20} {nb:>8}")
        for s in resume["outputs"]:
            print(f"  {s['name']:<16} {s['rows']:>8} lignes {s['files']:>4} fichiers {s['size_mb']:>8} Mo")
