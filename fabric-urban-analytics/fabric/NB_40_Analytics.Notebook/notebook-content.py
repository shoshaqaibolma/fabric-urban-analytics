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

# ## NB_40 Analytics & visualisation
# Answers the project's key analytical questions from the Gold layer:
# 1. Traffic intensity vs air quality (PM2.5 / NO2) in NYC
# 2. Zones / hours with the strongest demand-pollution link
# 3. Revenue per trip in USD vs EUR and the FX effect
# 4. Multi-year mobility & economic growth vs environmental quality
# (Power BI reports on the Warehouse are optional; these charts work without them.)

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

import matplotlib.pyplot as plt
from urban_analytics import analytics as A

gold = lambda t: ctx.lake.read_table(spark, "gold", t).toPandas()
daily = gold("mart_mobility_air_quality_daily")
hourly = gold("mart_weather_mobility_hourly")
fx = gold("mart_revenue_fx_monthly")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Q1 - traffic intensity vs air quality
corr = A.correlation_table(daily, x="taxi_trips", ys=["pm25_avg_ugm3", "no2_avg_ppb"], by="borough")
display(corr)
fig = A.plot_trips_vs_pollution(daily, borough="Manhattan")
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Q2 - which boroughs / hours show the strongest link (hourly granularity)
display(A.hourly_link(hourly, x="taxi_trips", y="pm25_ugm3"))
fig = A.plot_hour_of_day_profile(hourly)
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Q3 - revenue per trip USD vs EUR and FX impact
display(fx[["year_month", "avg_revenue_per_trip_usd", "avg_revenue_per_trip_eur", "avg_usd_per_eur", "fx_effect_eur"]])
fig = A.plot_revenue_usd_eur(fx)
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Q4 - long-term growth vs environmental quality (meaningful once several years are loaded)
trend = A.yearly_trend(daily, fx)
display(trend)
fig = A.plot_weather_effect(hourly)
plt.show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
