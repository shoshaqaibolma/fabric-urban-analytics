#!/usr/bin/env python
"""Deploy the repository to a Fabric workspace (CI/CD alternative to UI-driven Git sync).

Steps
1. publish all item definitions in ``fabric/`` with Microsoft's ``fabric-cicd`` library
   (logical-ID rebinding + ``fabric/parameter.yml`` find/replace per environment);
2. upload the ``urban_analytics`` wheel (built from ``src/``) to the ENV_UrbanAnalytics
   environment as a custom library and publish the environment; also copy it to
   ``LH_Bronze/Files/libs`` (fallback used by the notebook bootstrap cell);
3. create / update refresh schedules from ``deploy/schedules.yml``.

Auth: service principal from env vars (AZURE_TENANT_ID / AZURE_CLIENT_ID / AZURE_CLIENT_SECRET)
or the Azure CLI login. Example::

    python -m build --wheel
    python deploy/deploy.py --environment DEV --workspace-id <guid> --wheel dist/urban_analytics-1.0.0-py3-none-any.whl
"""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import os
import sys
import time
from pathlib import Path

import requests
import yaml

ROOT = Path(__file__).resolve().parents[1]
API = "https://api.fabric.microsoft.com/v1"
ITEM_TYPES = ["Lakehouse", "Environment", "Notebook", "Dataflow", "Warehouse", "DataPipeline"]
log = logging.getLogger("deploy")


def credential():
    from azure.identity import AzureCliCredential, ClientSecretCredential

    if os.environ.get("AZURE_CLIENT_SECRET"):
        return ClientSecretCredential(os.environ["AZURE_TENANT_ID"], os.environ["AZURE_CLIENT_ID"],
                                      os.environ["AZURE_CLIENT_SECRET"])
    return AzureCliCredential()


class Fabric:
    def __init__(self, cred, workspace_id: str):
        self.cred, self.ws = cred, workspace_id

    def _h(self):
        return {"Authorization": f"Bearer {self.cred.get_token('https://api.fabric.microsoft.com/.default').token}"}

    def request(self, method: str, path: str, **kw):
        for _attempt in range(6):
            r = requests.request(method, f"{API}{path}", headers=self._h(), timeout=120, **kw)
            if r.status_code == 429:
                time.sleep(int(r.headers.get("Retry-After", 10)))
                continue
            if r.status_code == 202 and "Location" in r.headers and method != "GET":
                self._wait(r.headers["Location"])
            r.raise_for_status()
            return r
        r.raise_for_status()
        return r

    def _wait(self, url: str) -> None:
        for _ in range(120):
            r = requests.get(url, headers=self._h(), timeout=60)
            status = (r.json() or {}).get("status", "") if r.content else ""
            if status in ("Succeeded", "Completed", ""):
                return
            if status in ("Failed", "Cancelled"):
                raise RuntimeError(f"long running operation failed: {r.text}")
            time.sleep(5)

    def item_id(self, name: str, typ: str) -> str:
        items = self.request("GET", f"/workspaces/{self.ws}/items", params={"type": typ}).json()["value"]
        for it in items:
            if it["displayName"] == name:
                return it["id"]
        raise KeyError(f"{typ} '{name}' not found in workspace {self.ws}")


def publish_items(args, cred) -> None:
    from fabric_cicd import (
        FabricWorkspace,
        append_feature_flag,
        publish_all_items,
        unpublish_all_orphan_items,
    )

    # parameter.yml reads connection ids / endpoints from CI secrets via $ENV:<name>
    append_feature_flag("enable_environment_variable_replacement")
    ws = FabricWorkspace(workspace_id=args.workspace_id, repository_directory=str(ROOT / "fabric"),
                         item_type_in_scope=ITEM_TYPES, environment=args.environment, token_credential=cred)
    publish_all_items(ws)
    if args.remove_orphans:
        unpublish_all_orphan_items(ws)


def upload_wheel(fab: Fabric, wheel: Path) -> None:
    env_id = fab.item_id("ENV_UrbanAnalytics", "Environment")
    with open(wheel, "rb") as fh:
        fab.request("POST", f"/workspaces/{fab.ws}/environments/{env_id}/staging/libraries",
                    files={"file": (wheel.name, fh, "application/octet-stream")})
    fab.request("POST", f"/workspaces/{fab.ws}/environments/{env_id}/staging/publish")
    log.info("published %s to ENV_UrbanAnalytics", wheel.name)

    from azure.storage.filedatalake import DataLakeServiceClient

    svc = DataLakeServiceClient("https://onelake.dfs.fabric.microsoft.com", credential=fab.cred)
    lh_id = fab.item_id("LH_Bronze", "Lakehouse")
    fc = svc.get_file_system_client(fab.ws).get_file_client(f"{lh_id}/Files/libs/{wheel.name}")
    with open(wheel, "rb") as fh:
        fc.upload_data(fh, overwrite=True)
    log.info("copied wheel to LH_Bronze/Files/libs")


def apply_schedules(fab: Fabric, environment: str) -> None:
    spec = yaml.safe_load((ROOT / "deploy" / "schedules.yml").read_text())
    start = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    for s in spec["schedules"]:
        item_id = fab.item_id(s["item"], s["type"])
        body = {"enabled": bool(s["enabled"].get(environment, False)),
                "configuration": {**s["configuration"], "localTimeZoneId": spec["timezone"],
                                  "startDateTime": start.isoformat().replace("+00:00", "Z"),
                                  "endDateTime": (start + dt.timedelta(days=365 * 3)).isoformat().replace("+00:00", "Z")}}
        base = f"/workspaces/{fab.ws}/items/{item_id}/jobs/{s['job_type']}/schedules"
        existing = fab.request("GET", base).json().get("value", [])
        if existing:
            fab.request("PATCH", f"{base}/{existing[0]['id']}", json=body)
        else:
            fab.request("POST", base, json=body)
        log.info("schedule %s -> %s (enabled=%s)", s["item"], s["configuration"], body["enabled"])


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--environment", required=True, choices=["DEV", "PROD"])
    ap.add_argument("--workspace-id", default=os.environ.get("FABRIC_WORKSPACE_ID"))
    ap.add_argument("--wheel", type=Path, help="built urban_analytics wheel to upload")
    ap.add_argument("--skip-items", action="store_true")
    ap.add_argument("--skip-schedules", action="store_true")
    ap.add_argument("--remove-orphans", action="store_true", help="delete workspace items no longer in git")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if not args.workspace_id:
        ap.error("--workspace-id or FABRIC_WORKSPACE_ID is required")
    cred = credential()
    fab = Fabric(cred, args.workspace_id)
    if not args.skip_items:
        publish_items(args, cred)
    if args.wheel:
        upload_wheel(fab, args.wheel)
    if not args.skip_schedules:
        apply_schedules(fab, args.environment)
    return 0


if __name__ == "__main__":
    sys.exit(main())
