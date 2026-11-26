# Urban Analytics on Microsoft Fabric

Unified analytics platform that integrates **mobility** (NYC TLC yellow taxi trips), **environment**
(OpenAQ air quality, Open-Meteo weather) and **economy** (World Bank GDP, ECB USD/EUR FX) data on
Microsoft Fabric, using a Bronze → Silver → Gold medallion architecture, a Warehouse star schema
and dashboards. Two external integrations sit on top: a weather → TimescaleDB → Grafana time series
and a Great Expectations data quality bot for Telegram.

The core design goal is **extensibility** (spec, Expected outcomes: *"a replicable framework to extend
with other open datasets (e.g. weather, traffic sensors, energy)"*). Every dataset is described by
**one YAML file**. Ingestion, cleansing, de-duplication, quality checks, docs and lineage are
generated from that metadata. Weather was onboarded exactly this way, with no Python code
([docs/extending.md](docs/extending.md)).

```mermaid
flowchart LR
  subgraph SRC[Open data sources]
    TLC[(TLC monthly Parquet)]
    AQ[(OpenAQ v3 API)]
    WB[(World Bank API)]
    ECB[(ECB SDMX CSV)]
    OM[(Open-Meteo API)]
  end
  subgraph FABRIC[Microsoft Fabric workspace - Git integrated]
    direction LR
    PL[[Data Pipelines<br/>PL_Master_Daily / PL_Refresh_Hourly<br/>PL_Ingest_NYC_Taxi]]
    DF[[Dataflows Gen2<br/>OpenAQ / World Bank / ECB]]
    NB[[Notebooks + urban_analytics wheel<br/>metadata-driven engine]]
    B[(LH_Bronze<br/>raw files + raw Delta)]
    S[(LH_Silver<br/>clean Delta + quarantine)]
    G[(LH_Gold<br/>dims / facts / marts)]
    WH[(WH_Gold<br/>star schema + RLS)]
    GX{{Great Expectations<br/>DQ gate}}
  end
  TLC -- Copy activity --> B
  AQ & WB & ECB -- Dataflow Gen2 --> B
  OM -- notebook connector --> B
  B --> S --> G --> WH --> PBI[Power BI / NB_40 analytics]
  S -.-> GX -.-> G
  G -- weather_sync job --> TS[(TimescaleDB)] --> GF[Grafana]
  S & G -. on demand / daily .-> BOT[Telegram DQ bot]
  PL --- DF & NB
```

## What is where

| Requirement (project spec) | Implementation |
|---|---|
| Workspace with Lakehouse, Data Factory (Dataflow Gen2 + Pipelines), Warehouse, Notebooks | [`fabric/`](fabric) (Fabric Git-integration format, deployable with `fabric-cicd`) |
| **Phase 1 Bronze**: Pipeline for taxi Parquet; Dataflows Gen2 for OpenAQ, World Bank, ECB; raw data in OneLake | `PL_Ingest_NYC_Taxi` (plan → ForEach → Copy → load), `DF_OpenAQ`, `DF_WorldBank_GDP`, `DF_ECB_FX`, [`bronze.py`](src/urban_analytics/bronze.py) + [connectors](src/urban_analytics/connectors) |
| **Phase 2 Silver**: standardize schemas, dedup, normalize, date/time enrichment (PySpark) | declarative [silver engine](src/urban_analytics/silver.py) driven by [`conf/sources/*.yml`](src/urban_analytics/conf/sources) |
| **Phase 3 Gold**: star schema FactTaxiDaily, FactAirQualityDaily, DimDate, DimZone, DimFX, DimGDP + aggregates | [gold SQL models](src/urban_analytics/conf/gold) → [`WH_Gold.Warehouse`](fabric/WH_Gold.Warehouse) (`dw.*`, loaded by `etl.usp_load_star_schema`) |
| **Phase 4** dashboards: mobility, air quality, correlation, economic impact | `NB_40_Analytics` + [`analytics.py`](src/urban_analytics/analytics.py), Warehouse views `rpt.vw_*` for Power BI, [docs/analytics.md](docs/analytics.md) |
| **Phase 5** governance: Purview lineage, RLS, refresh schedules | [docs/governance.md](docs/governance.md), `sec.BoroughFilter` RLS policy, [`deploy/schedules.yml`](deploy/schedules.yml) (daily + hourly) |
| Documentation: data dictionary, lineage diagrams, governance policies | [data dictionary](docs/data_dictionary.md) and [lineage](docs/lineage.md) are generated from metadata; [governance](docs/governance.md) |
| **Extendability** | [docs/extending.md](docs/extending.md); covered by tests (`test_new_source_end_to_end_with_yaml_only`) |
| All code under source control | this repository: Fabric items, SQL, M, Python, YAML, dashboards, CI/CD |
| Integration 1: weather → time-series DB job → Grafana | [`weather_open_meteo.yml`](src/urban_analytics/conf/sources/weather_open_meteo.yml), [`weather_sync`](src/urban_analytics/integrations/weather_sync), [`integrations/`](integrations) (TimescaleDB + Grafana as code), [docs/integrations.md](docs/integrations.md) |
| Integration 2: Great Expectations + Telegram trigger → DQ report | GX suites in each source YAML, [`quality/`](src/urban_analytics/quality), [`dq_bot`](src/urban_analytics/integrations/dq_bot), [docs/integrations.md](docs/integrations.md) |

## Repository layout

```
src/urban_analytics/          Python package (built as a wheel, attached to the Fabric Environment)
  conf/environments/          local / dev / prod: storage (local disk vs OneLake), secrets, overrides
  conf/sources/*.yml          ONE FILE PER DATASET: ingestion + bronze contract + silver spec + GX checks
  conf/gold/                  gold models (Spark SQL) and their dependency graph
  conf/quality/settings.yml   gold-level GX suites, validation scopes, pipeline gate settings
  connectors/                 plugin registry: http_file, rest_json (generic), openaq_v3 (custom)
  bronze.py silver.py gold.py layer engines;  ops.py run log (incremental processing + audit)
  quality/                    GX suite builder, Spark/pandas runners, report renderers
  integrations/               weather_sync (TimescaleDB), dq_bot (Telegram), lake_reader (OneLake)
fabric/                       Fabric workspace items (lakehouses, environment, notebooks, pipelines,
                              dataflows, warehouse SQL project) + parameter.yml for fabric-cicd
deploy/                       deploy.py (fabric-cicd publish, wheel upload, schedules), schedules.yml
integrations/                 docker-compose: TimescaleDB + Grafana (provisioned) + sync job + bot
scripts/                      fixture generator, warehouse DDL generator, Fabric item checker
tests/                        unit, Spark end-to-end, PostgreSQL integration tests
docs/                         architecture, extending, deployment, governance, integrations, analytics
```

## Quick start (local, no Fabric needed)

The whole platform runs locally on Spark + Delta Lake against **format-faithful synthetic API
responses** (same JSON/CSV/Parquet shapes, schema drift, pagination and data quirks as the real APIs).

```bash
python -m venv .venv && . .venv/bin/activate
```

```bash
pip install -e ".[dev]"
```

```bash
python scripts/generate_fixtures.py      # tests/fixtures/http (gitignored)
```

```bash
ua validate && ua --env local run        # bronze -> silver -> GX -> gold into ./.lake
```

```bash
ua dq --tables all --html reports/dq.html
```

```bash
pytest -m "not postgres"                  # unit + Spark end-to-end tests
```

Switch `http.mode` to `live` in `conf/environments/local.yml` (and set `OPENAQ_API_KEY`) to call the
real APIs from your machine. Deployment to Fabric: [docs/deployment.md](docs/deployment.md).
External integrations: `cd integrations && cp .env.example .env && docker compose up -d --build`.

## Documentation

* [Architecture & design decisions](docs/architecture.md)
* [Extending the platform with a new dataset](docs/extending.md)
* [Deployment, Git integration & CI/CD](docs/deployment.md)
* [Governance, security & monitoring](docs/governance.md)
* [Analytics: key questions & dashboards](docs/analytics.md)
* [External integrations: TimescaleDB/Grafana and the Telegram DQ bot](docs/integrations.md)
* [Data dictionary](docs/data_dictionary.md) · [Lineage](docs/lineage.md) (generated)
