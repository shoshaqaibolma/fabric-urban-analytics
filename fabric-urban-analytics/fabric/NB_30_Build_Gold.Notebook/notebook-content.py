# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "ce13a538-d0de-5192-a039-79e741db4b33",
# META       "default_lakehouse_name": "LH_Gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000",
# META       "known_lakehouses": [
# META         {
# META           "id": "0952ccf9-ee65-5bf1-acbf-f2dfe289a856"
# META         },
# META         {
# META           "id": "85082f00-c525-5a46-9883-ee56f42e82f8"
# META         },
# META         {
# META           "id": "ce13a538-d0de-5192-a039-79e741db4b33"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "a9562178-fd23-520a-8eb2-bcb8198a7a7e",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# MARKDOWN ********************

# ## NB_30 Gold models
# Runs the Spark SQL models in `conf/gold` in dependency order. With `sources != "all"` only models
# affected by those sources are rebuilt (e.g. the hourly pipeline rebuilds weather/air quality marts only).
# The Warehouse star schema is loaded afterwards by `etl.usp_load_star_schema` (pipeline activity).

# PARAMETERS CELL ********************

env = "dev"              # conf/environments/<env>.yml
run_date = ""            # yyyy-mm-dd, default today
run_id = ""              # pass @pipeline().RunId from pipelines for end-to-end lineage
sources = "all"          # names | tag:<tag> | domain:<domain> | all
start_date = ""          # optional explicit ingest window
end_date = ""
full_refresh = "false"
force = "false"
extra_conf_dirs = ""     # e.g. /lakehouse/default/Files/conf to onboard sources without a new wheel
models = "all"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Bootstrap: the project code ships as the `urban_analytics` wheel attached to ENV_UrbanAnalytics.
# Fallback for ad-hoc runs: install the wheel that deploy/deploy.py uploads to LH_Bronze/Files/libs.
import json, logging
import notebookutils
try:
    import urban_analytics  # noqa: F401
except ImportError:
    _ws = notebookutils.runtime.context["currentWorkspaceId"]
    _libs = f"abfss://{_ws}@onelake.dfs.fabric.microsoft.com/LH_Bronze.Lakehouse/Files/libs"
    _whl = sorted(f.path for f in notebookutils.fs.ls(_libs) if f.name.endswith(".whl"))[-1]
    notebookutils.fs.cp(_whl, "file:/tmp/" + _whl.rsplit("/", 1)[-1])
    get_ipython().run_line_magic("pip", "install --quiet /tmp/" + _whl.rsplit("/", 1)[-1])
    import urban_analytics  # noqa: F401

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", force=True)
from urban_analytics.context import build_context

ctx = build_context(env=env, spark=spark, run_date=run_date or None, run_id=run_id or None,
                    extra_conf_dirs=[d for d in extra_conf_dirs.split(",") if d] if extra_conf_dirs else None,
                    start_date=start_date or None, end_date=end_date or None,
                    full_refresh=str(full_refresh).lower() == "true", force=str(force).lower() == "true")
print(f"env={ctx.env.name} run_id={ctx.run_id} run_date={ctx.run_date} lake_root={ctx.lake.root}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from urban_analytics.gold import run_gold
from urban_analytics.pipeline import summarize

results = run_gold(ctx, models=models, sources=None if sources == "all" else sources, fail_fast=False)
print(summarize(results))
failed = [r for r in results if r.status == "failed"]
if failed:
    raise RuntimeError(f"gold failed for {[r.source for r in failed]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# keep gold tables compact for Direct Lake / SQL endpoint
from delta.tables import DeltaTable
for r in results:
    if r.status == "success":
        DeltaTable.forPath(spark, ctx.lake.table_path("gold", r.source)).optimize().executeCompaction()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Force the LH_Gold SQL analytics endpoint to pick up new / changed Delta tables *before* the
# pipeline's Load_Warehouse_Star_Schema step reads them. The endpoint otherwise syncs lazily,
# which is why the first warehouse load on 26 Nov 2026 failed until a rerun.
# API: POST /v1/workspaces/{ws}/sqlEndpoints/{id}/refreshMetadata (long-running operation).
import time
import sempy.fabric as fabric


def refresh_sql_endpoint(lakehouse: str, timeout_s: int = 900) -> list[dict]:
    client = fabric.FabricRestClient()
    ws = notebookutils.runtime.context["currentWorkspaceId"]
    sql_id = next(e["id"] for e in client.get(f"v1/workspaces/{ws}/sqlEndpoints").json()["value"] if e["displayName"] == lakehouse)
    resp = client.post(f"v1/workspaces/{ws}/sqlEndpoints/{sql_id}/refreshMetadata", json={})
    if resp.status_code == 202:  # long-running: poll the operation, then fetch its result
        loc, deadline = resp.headers["Location"], time.time() + timeout_s
        while True:
            time.sleep(int(resp.headers.get("Retry-After", 5)))
            op = client.get(loc)
            op.raise_for_status()
            state = op.json().get("status")
            if state == "Succeeded":
                resp = client.get(loc.rstrip("/") + "/result")
                break
            if state in ("Failed", "Cancelled"):
                raise RuntimeError(f"{lakehouse} SQL endpoint metadata refresh {state}: {op.text[:500]}")
            if time.time() > deadline:
                raise TimeoutError(f"{lakehouse} SQL endpoint metadata refresh still running after {timeout_s}s")
    resp.raise_for_status()
    tables = (resp.json() if resp.content else {}).get("value", [])
    failed = [t for t in tables if t.get("status") == "Failure"]
    updated = sum(t.get("status") == "Success" for t in tables)
    print(f"{lakehouse} SQL endpoint synced: {len(tables)} tables, {updated} updated, {len(failed)} failed")
    if failed:
        raise RuntimeError(f"SQL endpoint sync failed for {[t.get('tableName') for t in failed]}: {failed[:3]}")
    return tables


sync_results = refresh_sql_endpoint(ctx.env.lakehouses["gold"])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

notebookutils.notebook.exit(json.dumps({"status": "ok", "run_id": ctx.run_id,
    "results": [r.__dict__ for r in results]}, default=str))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
