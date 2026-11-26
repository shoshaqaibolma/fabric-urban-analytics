# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "85082f00-c525-5a46-9883-ee56f42e82f8",
# META       "default_lakehouse_name": "LH_Silver",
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

# ## NB_20 Silver transformation
# Applies each source's declarative `silver` spec (column mapping & casting, surrogate keys, date/time
# enrichment, validation rules with quarantine, de-duplication) and merges into `LH_Silver`.
# Only bronze batches not yet processed are read (run log), unless `full_refresh = "true"`.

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

from urban_analytics.pipeline import summarize
from urban_analytics.silver import run_silver

results = run_silver(ctx, sources)
print(summarize(results))
failed = [r for r in results if r.status == "failed"]
if failed:
    raise RuntimeError(f"silver failed for {[r.source for r in failed]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# quarantine overview (rows rejected by silver rules in this run)
from pyspark.sql import functions as F
for s in ctx.cfg.select_sources(sources):
    q = f"{s.silver_table}_quarantine"
    if ctx.lake.table_exists(spark, "silver", q):
        df = ctx.lake.read_table(spark, "silver", q).where(F.col("_rejected_run_id") == ctx.run_id)
        df.select(F.explode("_dq_failed_rules").alias("rule")).groupBy("rule").count().show(truncate=False)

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
