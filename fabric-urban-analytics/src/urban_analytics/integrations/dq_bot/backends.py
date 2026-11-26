"""Where the Great Expectations suites are executed.

* ``local``  - inside the bot process: Delta tables are read from OneLake (or local disk) with
               ``deltalake`` and validated with GX's pandas engine. Fast for the recent-days scope.
* ``fabric`` - the bot triggers ``NB_50_Data_Quality`` through the Fabric Job Scheduler REST API
               (GX on Spark, full scale), waits for completion and downloads the JSON report the
               notebook writes to ``LH_Gold/Files/dq_reports``.
Both return the same :class:`~urban_analytics.quality.DQReport`.
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from collections.abc import Callable

from ...quality import DQReport, run_quality_pandas
from ...quality.suites import DQTarget
from ..lake_reader import LakeReader

log = logging.getLogger(__name__)
Progress = Callable[[str], None]


class LocalGXBackend:
    name = "local"

    def __init__(self, env: str | None = None):
        self.reader = LakeReader(env)
        self.cfg = self.reader.cfg

    def _load(self, target: DQTarget, recent_days: int | None, max_rows: int):
        if not self.reader.exists(target.layer, target.table):
            raise FileNotFoundError(f"{target.layer}.{target.table} does not exist")
        return self.reader.read_recent(target.layer, target.table, target.date_column, recent_days,
                                       columns=target.columns() or None, max_rows=max_rows)

    def run(self, tables: str | None, progress: Progress | None = None) -> DQReport:
        return run_quality_pandas(self.cfg, self._load, tables=tables, progress=progress)


class FabricNotebookBackend:
    name = "fabric"
    API = "https://api.fabric.microsoft.com/v1"

    def __init__(self, env: str | None = None, workspace_id: str | None = None, notebook_id: str | None = None,
                 timeout_s: int = 3600):
        self.reader = LakeReader(env)
        self.cfg = self.reader.cfg
        self.ws = workspace_id or os.environ["FABRIC_WORKSPACE_ID"]
        self.nb = notebook_id or os.environ["FABRIC_DQ_NOTEBOOK_ID"]
        self.timeout_s = timeout_s
        from azure.identity import ClientSecretCredential, DefaultAzureCredential

        self.cred = (ClientSecretCredential(os.environ["AZURE_TENANT_ID"], os.environ["AZURE_CLIENT_ID"],
                                            os.environ["AZURE_CLIENT_SECRET"])
                     if os.environ.get("AZURE_CLIENT_SECRET") else DefaultAzureCredential())

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.cred.get_token('https://api.fabric.microsoft.com/.default').token}"}

    def run(self, tables: str | None, progress: Progress | None = None) -> DQReport:
        import requests

        run_id = "bot" + uuid.uuid4().hex[:9]
        params = {"env": {"value": self.cfg.env.name, "type": "string"},
                  "tables": {"value": tables or "all", "type": "string"},
                  "run_id": {"value": run_id, "type": "string"},
                  "fail_on_critical": {"value": "false", "type": "string"}}
        r = requests.post(f"{self.API}/workspaces/{self.ws}/items/{self.nb}/jobs/instances?jobType=RunNotebook",
                          headers=self._headers(), json={"executionData": {"parameters": params}}, timeout=60)
        r.raise_for_status()
        location = r.headers["Location"]
        if progress:
            progress("Fabric notebook NB_50_Data_Quality started")
        deadline = time.monotonic() + self.timeout_s
        status = "NotStarted"
        while time.monotonic() < deadline:
            time.sleep(15)
            job = requests.get(location, headers=self._headers(), timeout=60).json()
            status = job.get("status", status)
            if progress:
                progress(f"Fabric job status: {status}")
            if status in ("Completed", "Failed", "Cancelled", "Deduped"):
                break
        if status != "Completed":
            raise RuntimeError(f"Fabric DQ notebook ended with status {status}")
        return self._download_report(run_id)

    def _download_report(self, run_id: str) -> DQReport:
        from azure.storage.filedatalake import DataLakeServiceClient

        svc = DataLakeServiceClient("https://onelake.dfs.fabric.microsoft.com", credential=self.cred)
        fs = svc.get_file_system_client(self.ws)
        folder = f"{self.cfg.env.lakehouses['gold']}.Lakehouse/Files/dq_reports"
        matches = [p.name for p in fs.get_paths(folder) if p.name.endswith(f"_{run_id}.json")]
        if not matches:
            raise FileNotFoundError(f"report for run {run_id} not found in {folder}")
        data = fs.get_file_client(matches[0]).download_file().readall()
        return DQReport.from_dict(json.loads(data))


def make_backend(kind: str | None = None, env: str | None = None):
    kind = (kind or os.environ.get("DQ_BACKEND", "local")).lower()
    if kind == "fabric":
        return FabricNotebookBackend(env)
    if kind == "local":
        return LocalGXBackend(env)
    raise ValueError(f"unknown DQ backend '{kind}' (local | fabric)")
