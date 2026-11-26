# Extending the platform with a new dataset

The spec's expected outcome is *"a replicable framework to extend with other open datasets (e.g.
weather, traffic sensors, energy)"*. In this repository a new dataset is **a YAML file**. Python is
only needed when an API cannot be described declaratively (then you write a connector plugin) or when
a rule is easier to express in code (a transform hook).

## Worked example 1: weather (already done this way)

[`conf/sources/weather_open_meteo.yml`](../src/urban_analytics/conf/sources/weather_open_meteo.yml)
added hourly weather for the five boroughs with **zero Python**:

| Concern | YAML block | What the framework does |
|---|---|---|
| Acquisition | `ingestion.connector: rest_json`, `iterate.location: […]`, `record_format: columnar`, `window.chunk_days` | one request per borough and window chunk, column arrays → rows, lands JSON lines |
| Incremental | `incremental: {strategy: window, lookback_days: 7}` | window from last watermark − 7 days (ERA5 revisions) |
| Bronze contract | `bronze.schema` | casts, typed NULLs for missing columns, lineage columns |
| Silver | `silver.columns` (incl. WMO code → `weather_category`), `datetime_enrich`, `rules`, `dedup`, `write_mode: merge` | typed, enriched, quarantined, merged on `(borough, observed_at)` |
| Quality | `quality.silver` GX expectations | suite runs in the DQ gate, the DQ notebook and the Telegram bot |
| Gold | `fact_weather_daily.sql`, `mart_weather_mobility_hourly.sql` + 2 entries in `models.yml` | joined with taxi demand and air quality; feeds TimescaleDB |
| Warehouse | `warehouse_table: dw.FactWeatherDaily` + `python scripts/generate_warehouse_sql.py` | DDL + load statement generated |
| Docs | `ua docs` | data dictionary + lineage regenerated |

## Worked example 2: traffic sensors (step by step)

NYC publishes *Automated Traffic Volume Counts* as a Socrata JSON API with `$limit/$offset` paging.

1. **Create `src/urban_analytics/conf/sources/nyc_traffic_counts.yml`**. In Fabric, you can instead
   put it in `LH_Bronze/Files/conf/sources/` and pass `extra_conf_dirs=/lakehouse/default/Files/conf`
   to the notebooks, which needs no new wheel:

   ```yaml
   name: nyc_traffic_counts
   description: Automated traffic volume counts per street segment (15 min)
   domain: mobility
   schedule: daily
   ingestion:
     engine: notebook
     connector: rest_json
     tags: [daily, mobility]
     incremental: {strategy: window, lookback_days: 14}
     options:
       url: "https://data.cityofnewyork.us/resource/7ym2-wayt.json"
       params: {"$where": "yr >= {start_year}"}
       pagination: {type: offset, offset_param: "$offset", size_param: "$limit", size: 50000}
   bronze:
     table: nyc_traffic_counts_raw
     schema: {segmentid: string, vol: double, yr: int, m: int, d: int, hh: int, mm: int, boro: string}
   silver:
     table: traffic_counts
     columns:
       segment_id: {expr: segmentid, type: string}
       borough: {expr: boro, type: string}
       counted_at: {expr: "make_timestamp(yr, m, d, hh, mm, 0)", type: timestamp}
       volume: {expr: vol, type: double}
     datetime_enrich: [{column: counted_at, prefix: counted}]
     rules:
       - {name: volume_non_negative, condition: "volume >= 0"}
     dedup: {keys: [segment_id, counted_at]}
     write_mode: merge
   quality:
     silver:
       - expect_column_values_to_not_be_null: {column: counted_at, severity: critical}
       - expect_column_values_to_be_between: {column: volume, min_value: 0, max_value: 5000, mostly: 0.999}
   ```

2. **Validate:** `ua validate` checks connector names, types, write modes, keys, hooks, table-name
   clashes, expectation names and the gold dependency graph.
3. **Run locally:** `ua run --sources nyc_traffic_counts --layers bronze,silver,quality` (with
   `http.mode: live`, or add fixtures).
4. **Optional gold:** add `conf/gold/sql/fact_traffic_hourly.sql` (reference `{{ silver.traffic_counts }}`)
   and an entry in `models.yml` with `depends_on: [silver.traffic_counts]` and, if wanted,
   `warehouse_table: dw.FactTrafficHourly`. Then run `python scripts/generate_warehouse_sql.py`.
5. **Docs:** `ua docs`. Commit, open a PR, and CI validates and tests it. Merge, and the Fabric workspace
   syncs or is deployed by `deploy.yml`.

Nothing else changes. The daily pipeline already runs `NB_10/NB_20/NB_30` for `sources=all`, the DQ
gate picks up the new suite, and the Telegram bot lists the new table in `/tables`.
`tests/spark/test_pipeline_e2e.py::test_new_source_end_to_end_with_yaml_only` proves this flow
end to end, including offset pagination, de-duplication and quarantine.

## Extension points

| Need | Mechanism |
|---|---|
| New API with unusual protocol (auth handshake, discovery step, SOAP, …) | subclass `Connector` and register it with `@register_connector("name")`, or reference `"my_pkg.mod:MyConnector"` in YAML (see `connectors/openaq.py`) |
| Logic that is awkward in SQL expressions | `silver.pre_transform` / `post_transform: "module:function"` hooks, signature `(df, ctx, source) -> df` (see `transforms/geo.py`) |
| Different environments / engines | `conf/environments/<env>.yml` (+ `source_overrides`) |
| New quality rule types | any GX Core expectation name works; custom GX expectations can be imported in a hook module |
| Reference data | CSV in `conf/seeds/`, referenced as `{{ seed.<file> }}` in gold SQL |
| Parameters in SQL | `vars:` in the environment file, `{{ var.<name> }}` in gold SQL |
