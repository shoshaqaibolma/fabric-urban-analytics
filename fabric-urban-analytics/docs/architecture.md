# Architecture & design decisions

## Layers

| Layer | Fabric item | Content | Written by |
|---|---|---|---|
| Landing | `LH_Bronze/Files/landing/<source>/<period or batch>/` | immutable raw payloads (Parquet, CSV, JSON lines) | Copy activity, notebook connectors |
| Bronze | `LH_Bronze/Tables/<source>_raw…` | raw content, snake_case columns cast to a *bronze contract*, lineage columns | `NB_10_Ingest_Bronze`, Dataflows Gen2 |
| Ops | `LH_Bronze/Tables/ops_run_log` | append-only run log: batches, periods, watermarks, row counts | all layers |
| Silver | `LH_Silver/Tables/<entity>` (+ `<entity>_quarantine`) | typed, conformed, de-duplicated, date/time-enriched; rejected rows with reasons | `NB_20_Transform_Silver` |
| Gold | `LH_Gold/Tables/dim_* / fact_* / mart_*` | dimensional model + analytical marts (Spark SQL) | `NB_30_Build_Gold` |
| Warehouse | `WH_Gold` schemas `dw`, `rpt`, `etl`, `sec` | star schema for BI, reporting views, RLS | `etl.usp_load_star_schema` |
| DQ | `LH_Gold/Tables/ops_dq_results`, `LH_Gold/Files/dq_reports/` | Great Expectations results + HTML/JSON reports | `NB_50_Data_Quality`, Telegram bot |

## One engine, driven by metadata

```
conf/sources/<name>.yml  ──►  connector (acquire)  ──►  bronze loader  ──►  silver engine  ──►  GX suite
conf/gold/models.yml     ──►  gold engine (Spark SQL DAG)  ──►  warehouse DDL generator / load proc
```

Notebooks in `fabric/` are deliberately thin. They take parameters (env, sources, dates, run id),
build a `RunContext` and call the framework, so the logic is versioned, unit tested and identical
locally and in Fabric. The package ships as a wheel attached to the `ENV_UrbanAnalytics`
environment. YAML configuration is packaged *inside* the wheel, so code and metadata are always
deployed together. Extra conf directories (`UA_EXTRA_CONF_DIRS` / notebook parameter
`extra_conf_dirs`) can layer new sources on top without a rebuild.

### Ingestion engines

The spec asks for Pipelines for file copies and Dataflows Gen2 for the APIs. Each source declares its
`engine`:

* `pipeline`: `PL_Ingest_NYC_Taxi` asks `NB_10` (mode `plan`) which months are published and not yet
  loaded, copies them in a parallel `ForEach` → `Copy` (HTTP → Lakehouse Files), then `NB_10`
  *discovers* the landed files and loads them.
* `dataflow`: `DF_OpenAQ`, `DF_WorldBank_GDP`, `DF_ECB_FX` (Power Query M) append directly into the
  bronze tables, with the same columns, contract and lineage columns that the notebook connectors produce.
* `notebook`: Python connectors (`rest_json`, `http_file`, `openaq_v3`, or any plugin class).

Every source also has a notebook connector, so the engine can be switched per environment
(`source_overrides` in `conf/environments/*.yml`). Locally everything runs through the connectors.
In Fabric, a dataflow outage can be bridged with `force_notebook_engine`.

### Incremental processing & idempotency

* **Monthly files**: loaded periods are tracked in the run log. Re-runs skip them, and `force=true`
  reloads a month (`replaceWhere` on `_source_period`, so it is idempotent).
* **APIs**: rolling window from the last watermark minus `lookback_days` (late data). Bronze appends;
  silver de-duplicates on the natural key and `MERGE`s.
* **Silver** reads only bronze batches that silver has not processed yet (run log anti-join).
  Dataflow-landed sources are read in full and merged.
* **Gold** models are rebuilt from silver (cheap at this grain). The hourly pipeline only rebuilds
  models downstream of hourly sources (`select_models(sources=…)`).

### Data quality: two lines of defence

1. **Row-level rules** in silver (`rules:`). Failing rows are written to `<table>_quarantine` with the
   failing rule names, so they are never silently dropped.
2. **Dataset-level Great Expectations suites** (`quality:`): nulls, ranges, sets, uniqueness,
   distributions (mean, median, quantiles, stdev), row counts and column pairs. A `severity: critical`
   failure stops `PL_Master_Daily` before gold is built. Warnings are reported only.

### Time handling

TLC publishes local NYC wall-clock times. Open-Meteo is requested with `timezone=America/New_York`,
and OpenAQ provides `datetimeFrom.local`. Silver/gold timestamps are therefore NYC local time stored
in a Spark session pinned to UTC, so values are never shifted; `measured_at_utc` is kept for OpenAQ.
The TimescaleDB sync converts wall clock to `timestamptz` with the `America/New_York` zone.

### Star schema

```mermaid
erDiagram
  DimDate ||--o{ FactTaxiDaily : date_key
  DimZone ||--o{ FactTaxiDaily : pu_location_id
  DimFX   ||--o{ FactTaxiDaily : date_key
  DimDate ||--o{ FactAirQualityDaily : date_key
  DimLocation ||--o{ FactAirQualityDaily : location_id
  DimDate ||--o{ FactWeatherDaily : date_key
  DimGDP  }o--|| MartRevenueFxMonthly : "country_iso3, year"
  DimDate ||--o{ FactTaxiHourly : date_key
```

Revenue in EUR is computed in gold with the ECB rate of the day. ECB publishes no rates on weekends or
TARGET holidays, so `dim_fx` carries the last published rate forward and flags it
(`is_published_rate`). Warehouse DDL is generated from the gold Delta schemas
(`scripts/generate_warehouse_sql.py`), so gold and warehouse cannot drift apart.

## Key decisions

| Decision | Why |
|---|---|
| Metadata (YAML) + generic engines instead of one notebook per dataset | extendability, consistency, testability, and generated docs/lineage |
| Python package + thin notebooks | real unit/integration tests and code review; same code locally and in Fabric |
| Path-based Delta IO (`abfss://…/Tables/x`) | works across the three lakehouses without default-lakehouse coupling; tables are auto-discovered |
| Quarantine tables instead of dropping rows | auditability; shows exactly what data was rejected and why |
| Warehouse loaded via cross-database T-SQL from the Gold SQL endpoint | no extra copy tooling; one transactional proc; T-SQL RLS |
| GX suites in YAML, two engines (Spark in Fabric, pandas in the bot) | one definition, run at scale in pipelines and on demand from chat |
| Synthetic but format-faithful fixtures | CI and local runs without API keys or network; deterministic tests |
