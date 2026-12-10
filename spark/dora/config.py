# chemins HDFS du projet, tout est construit a partir de la racine du datalake (--root)
# ex : /user/hadoop/datalake sur docker, /user/<login>/datalake sur le cluster

from dataclasses import dataclass

REFERENCES = ["applications", "teams", "team_budgets", "services", "sla_contracts", "deployments"]

HBASE_TABLES = ["incidents", "app_status", "app_events", "requests", "sla_recent"]


@dataclass(frozen=True)
class Paths:
    root: str

    def _chemin(self, *morceaux):
        return "/".join([self.root.rstrip("/"), *morceaux])

    # zone raw (lecture seule)
    @property
    def raw_logs(self):
        return self._chemin("raw", "application_logs")

    @property
    def quality_samples(self):
        return self._chemin("raw", "quality_samples")

    # zone reference
    def reference(self, nom):
        if nom not in REFERENCES:
            raise ValueError(f"referentiel inconnu : {nom}")
        return self._chemin("reference", nom)

    # zone processed
    @property
    def logs_enriched(self):
        return self._chemin("processed", "logs_enriched")

    @property
    def kpi_app_daily(self):
        return self._chemin("processed", "kpi_app_daily")

    @property
    def kpi_team_daily(self):
        return self._chemin("processed", "kpi_team_daily")

    @property
    def incidents(self):
        return self._chemin("processed", "incidents")

    @property
    def dora_metrics(self):
        return self._chemin("processed", "dora_metrics")

    @property
    def dora_deployments(self):
        return self._chemin("processed", "dora_deployments")

    def hbase_export(self, table):
        if table not in HBASE_TABLES:
            raise ValueError(f"table hbase inconnue : {table}")
        return self._chemin("processed", "hbase_export", table)

    # zone audit
    def rejects(self, run_id):
        return self._chemin("audit", "rejects", f"run_id={run_id}")

    def runs(self, run_id):
        return self._chemin("audit", "runs", f"run_id={run_id}")

    @property
    def hive_checks(self):
        return self._chemin("audit", "hive_checks")
