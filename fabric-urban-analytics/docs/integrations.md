# External integrations

Both integrations run **outside Fabric** (docker-compose in [`integrations/`](../integrations)). They
read the lakehouse Delta tables straight from OneLake (`abfss://<workspace>@onelake.dfs.fabric.microsoft.com/...`)
with the `deltalake` library and a read-only service principal. Locations come from the same
`conf/environments/<env>.yml` the Spark jobs use.

```bash
cd integrations && cp .env.example .env    # fill in SP credentials, passwords, Telegram token
```

```bash
docker compose up -d --build              # timescaledb, weather-sync, grafana (http://localhost:3000), dq-bot
```

---

## 1. Weather → TimescaleDB → Grafana

### Data flow

1. **Weather ingestion** is a regular framework source: `weather_open_meteo` (Open-Meteo historical API,
   hourly, 5 borough centroids, 13 variables), declared in YAML only. See [extending.md](extending.md).
2. **Enrichment in Gold**: `mart_weather_mobility_hourly` joins each borough-hour of weather with
   taxi demand (`fact_taxi_hourly`) and air quality (OpenAQ, nearest borough). It adds derived
   features: WMO `weather_category`, `temperature_band`, `is_precipitating`, 3-hour precipitation sum,
   24-hour temperature change, and a **demand index** (trips relative to the borough's typical value
   for that weekday and hour). Its column list is a declared contract (`models.yml`).
3. **External job** [`weather_sync`](../src/urban_analytics/integrations/weather_sync/job.py), container
   `weather-sync`, runs every `SYNC_INTERVAL_SECONDS` (APScheduler; `--once` for cron/K8s CronJob):
   * reads the high-water mark `max(time)` from TimescaleDB;
   * reads only gold rows newer than *watermark − `SYNC_OVERLAP_HOURS`* (pyarrow predicate push-down
     on the Delta table), so late taxi/air-quality data updates hours that were already synced;
   * converts NYC wall-clock to `timestamptz` (DST aware) and upserts with `COPY` into a temp table +
     `INSERT … ON CONFLICT (time, borough) DO UPDATE`, which is idempotent;
   * logs every run in `sync_runs` (status, rows, watermark, error).
4. **TimescaleDB** ([schema.sql](../src/urban_analytics/integrations/weather_sync/schema.sql),
   [timescale.sql](../src/urban_analytics/integrations/weather_sync/timescale.sql)): hypertable
   `weather_mobility_hourly` (30-day chunks), continuous aggregate `weather_mobility_daily` (NYC-day
   buckets, hourly refresh policy), and compression for chunks older than 180 days, segmented by borough.
   On plain PostgreSQL the job falls back to a normal table plus a view with the same name.
5. **Grafana** (provisioned as code): datasource [`timescaledb.yml`](../integrations/weather_tsdb/grafana/provisioning/datasources/timescaledb.yml)
   with a read-only role, and dashboard [`weather_mobility.json`](../integrations/weather_tsdb/grafana/dashboards/weather_mobility.json)
   built by [`build_dashboard.py`](../integrations/weather_tsdb/grafana/build_dashboard.py).

### Dashboard "NYC Weather × Mobility × Air Quality"

Variable `borough` (multi-select). Panels:

| Panel | Question it answers |
|---|---|
| Avg temperature, total precipitation, taxi trips, avg PM2.5, rainy-hours %, last sync | headline KPIs for the selected range, plus pipeline freshness |
| Temperature vs taxi demand (dual axis) | does demand follow temperature? |
| Precipitation vs demand index | does rain/snow increase demand relative to normal? |
| PM2.5 vs wind speed | dispersion: wind lowers pollution |
| Demand index by weather category / avg trips by temperature band | weather effect, controlled for time of week |
| Correlations by borough (`corr()` table) | temp~trips, rain~demand, trips~PM2.5, wind~PM2.5 per borough |
| Daily trips & temperature | served from the continuous aggregate |
| Hour-of-day profile dry vs precipitation | how rain reshapes the daily demand curve |
| Sync job runs + failure annotations | operational monitoring of the external job |

Every panel query is executed against PostgreSQL in CI (`test_weather_sync_and_grafana_queries`).

---

## 2. Great Expectations data quality + Telegram bot

### Checks

Expectations are declared next to each dataset (`quality:` in `conf/sources/*.yml`) and for gold models
in `conf/quality/settings.yml`. Any GX Core 1.x expectation can be used, with an extra
`severity: critical | warning`. The configured suites cover:

* **completeness**: `expect_column_values_to_not_be_null` (with `mostly` tolerances);
* **validity**: ranges, value sets, `row_condition` (e.g. mean PM2.5 only for `parameter == "pm25"`);
* **uniqueness**: single and compound keys;
* **distributions**: `mean`, `median`, `stdev`, quantile ranges (trip duration p05/p50/p95),
  proportion of unique values;
* **consistency**: `expect_column_pair_values_a_to_be_greater_than_b` (dropoff ≥ pickup), row counts.

Suites run on the **most recent N days of available data** (`recent_days`, per-table date column in
`settings.yml`), which keeps runs fast on multi-year tables.

### Where they run

| Trigger | Engine | Behaviour |
|---|---|---|
| `PL_Master_Daily` → `NB_50_Data_Quality` (silver) | Spark | **gate**: critical failure fails the pipeline before gold/warehouse |
| `PL_Master_Daily` → `NB_50_Data_Quality` (gold) | Spark | report only |
| Telegram `/dq …` or buttons | pandas in the bot (`DQ_BACKEND=local`) or the Fabric notebook via REST (`DQ_BACKEND=fabric`) | on demand report |
| Daily job in the bot (`DQ_DAILY_REPORT_TIME`) | same | report to subscribers, 🚨 header on critical failures |

Results are written to `LH_Gold.ops_dq_results` and `LH_Gold/Files/dq_reports/*.json|html` (Spark runs).

### Bot usage

1. Create a bot with **@BotFather** and put the token in `.env` (`TELEGRAM_BOT_TOKEN`).
2. Start the stack, send `/whoami` to the bot, and put your chat id in `TELEGRAM_ALLOWED_CHAT_IDS`.
3. Commands:

| Command | Effect |
|---|---|
| `/start`, `/help` | help + quick-action buttons (Run all · Silver · Gold · Taxi · Weather · Air quality · Last report) |
| `/dq` | run all suites |
| `/dq silver`, `/dq gold` | one layer |
| `/dq taxi_trips,weather_hourly` | specific tables (or source names, e.g. `/dq ecb_fx`) |
| `/tables` | tables with suites and number of expectations |
| `/last` | resend the last report |
| `/subscribe`, `/unsubscribe` | daily report + critical alerts |

While a run is in progress the bot edits a status message with progress. The result is a compact
message (status per table, failing expectations with observed vs expected values, 🔴 critical /
🟡 warning) plus an attached **self-contained HTML report** with every expectation. Example
message for the synthetic data:

```
⚠️ Data quality report — PASSED WITH WARNINGS
env local · engine pandas · run 26c0418ecd5d
50/51 expectations passed across 10 tables

✅ silver.fx_rates_daily — 100% (44 rows, 2025-01-29..2025-03-31)
⚠️ silver.taxi_trips — 92% (83,776 rows, 2025-01-29..2025-03-31)
   🟡 expect_column_quantile_values_to_be_between(trip_duration_min)
      observed=[6.417, 16.23, 50.37]
✅ silver.taxi_zones — 100% (265 rows, full table)
✅ silver.air_quality_measurements — 100% (24,472 rows, 2025-01-29..2025-03-31)
...
```

![HTML report](img/dq_report.png)

Without Telegram, the same report can be produced from the CLI:
`ua-dq-bot --once silver --html reports/dq.html` (pandas) or `ua dq --tables silver` (Spark).
