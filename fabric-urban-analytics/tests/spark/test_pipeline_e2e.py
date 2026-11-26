"""End-to-end: fixtures -> bronze -> silver -> GX -> gold (+ integrations) on local Spark + Delta."""

from __future__ import annotations

import json
import os
import textwrap

import pytest

from tests.conftest import write_test_env

pytestmark = pytest.mark.spark


@pytest.fixture(scope="session")
def e2e(tmp_path_factory, fixtures_dir):
    conf = tmp_path_factory.mktemp("conf")
    lake = tmp_path_factory.mktemp("lake")
    write_test_env(conf, lake, fixtures_dir)
    os.environ["UA_EXTRA_CONF_DIRS"] = str(conf)
    from urban_analytics.context import build_context
    from urban_analytics.pipeline import run

    ctx = build_context("test", run_date="2025-06-15")
    out = run(ctx, layers="bronze,silver,quality,gold,quality_gold")
    yield ctx, out, conf, lake
    os.environ.pop("UA_EXTRA_CONF_DIRS", None)


def table(ctx, layer, name):
    return ctx.lake.read_table(ctx.spark, layer, name)


def test_all_layers_succeed(e2e):
    _, out, _, _ = e2e
    statuses = {(r.layer, r.source): r.status for r in out["results"]}
    assert all(s == "success" for s in statuses.values()), statuses
    assert ("gold", "mart_weather_mobility_hourly") in statuses


def test_bronze_absorbs_schema_drift(e2e, fixtures_dir):
    import pyarrow.parquet as pq

    ctx, *_ = e2e
    expected = sum(pq.read_metadata(fixtures_dir / f"tlc/yellow_tripdata_2025-0{m}.parquet").num_rows for m in (1, 2, 3))
    bronze = table(ctx, "bronze", "nyc_taxi_yellow_trips")
    assert bronze.count() == expected
    # Jan file has "Airport_fee" (int passenger_count), Mar has "airport_fee" (double) -> one contract
    by_period = {r["_source_period"]: r["n"] for r in
                 bronze.where("airport_fee IS NOT NULL").groupBy("_source_period").count().withColumnRenamed("count", "n").collect()}
    assert set(by_period) == {"2025-01", "2025-02", "2025-03"}
    assert dict(bronze.dtypes)["passenger_count"] == "double"


def test_silver_cleans_dedups_and_quarantines(e2e):
    ctx, *_ = e2e
    from pyspark.sql import functions as F

    silver = table(ctx, "silver", "taxi_trips")
    assert silver.count() == silver.select("trip_id").distinct().count()
    assert {r[0] for r in silver.select("pickup_year_month").distinct().collect()} == {"2025-01", "2025-02", "2025-03"}
    assert silver.where("fare_amount < 0 OR dropoff_at < pickup_at OR pu_location_id > 265").count() == 0
    q = table(ctx, "silver", "taxi_trips_quarantine")
    rules = {r[0] for r in q.select(F.explode("_dq_failed_rules")).distinct().collect()}
    assert {"amounts_non_negative", "dropoff_after_pickup", "pickup_in_file_month", "valid_zones",
            "distance_in_range"} <= rules or {"amounts_non_negative", "pickup_in_file_month"} <= rules
    aq = table(ctx, "silver", "air_quality_measurements")
    assert aq.where("value < 0").count() == 0                       # -999 sentinels quarantined
    assert aq.groupBy("sensor_id", "measured_at_utc").count().where("count > 1").count() == 0
    assert {r[0] for r in aq.select("units_std").distinct().collect()} <= {"µg/m³", "ppb"}
    assert aq.where("borough IS NULL").count() == 0


def test_incremental_rerun_is_a_noop(e2e):
    ctx, *_ = e2e
    from urban_analytics.bronze import run_bronze
    from urban_analytics.silver import run_silver

    before = table(ctx, "silver", "taxi_trips").count()
    bronze = {r.source: r.status for r in run_bronze(ctx, "nyc_taxi_yellow,nyc_taxi_zones")}
    assert bronze["nyc_taxi_yellow"] == "no_new_data"                 # months already loaded
    silver = {r.source: r for r in run_silver(ctx, "nyc_taxi_yellow,nyc_taxi_zones")}
    assert silver["nyc_taxi_yellow"].status == "no_new_data"
    assert table(ctx, "silver", "taxi_trips").count() == before


def test_gold_star_schema_consistency(e2e):
    ctx, *_ = e2e
    from pyspark.sql import functions as F

    silver_trips = table(ctx, "silver", "taxi_trips").count()
    fact = table(ctx, "gold", "fact_taxi_daily")
    assert fact.agg(F.sum("trip_count")).collect()[0][0] == silver_trips
    assert fact.where("total_amount_eur IS NULL").count() == 0         # every day has an FX rate (ffill)
    r = fact.agg(F.sum("total_amount_usd").alias("usd"), F.sum("total_amount_eur").alias("eur")).collect()[0]
    assert 0.85 < r.eur / r.usd < 1.0
    fx = table(ctx, "gold", "dim_fx").orderBy("date").toPandas()
    assert fx["date"].diff().dropna().map(lambda d: d.days).eq(1).all()  # no calendar gaps
    assert not fx["is_published_rate"].all()                            # weekends were forward-filled
    assert table(ctx, "gold", "dim_zone").count() == 265
    hourly = table(ctx, "gold", "mart_weather_mobility_hourly")
    from urban_analytics.config import load_config

    contract = load_config("test").gold_model("mart_weather_mobility_hourly").columns
    assert hourly.columns == list(contract)
    assert hourly.where("taxi_trips IS NOT NULL").count() > 0


def test_dq_reports_written_and_pass_gate(e2e):
    ctx, out, _, lake = e2e
    report = out["dq_report"]
    assert report is not None and not report.has_critical_failures
    latest = json.loads((lake / "LH_Gold/Files/dq_reports/latest.json").read_text())
    assert latest["summary"]["status"] in ("PASSED", "PASSED WITH WARNINGS")
    assert table(ctx, "gold", "ops_dq_results").count() >= report.total


def test_dq_bot_local_backend_matches_spark(e2e):
    from urban_analytics.integrations.dq_bot.backends import LocalGXBackend

    report = LocalGXBackend("test").run("silver")
    assert report.engine == "pandas" and len(report.tables) == 6
    assert not report.has_critical_failures


def test_new_source_end_to_end_with_yaml_only(e2e, tmp_path):
    """Extendability: onboard 'nyc_traffic_counts' (offset-paginated JSON API) with a YAML file only."""
    ctx, _, conf, _ = e2e
    from urban_analytics.bronze import run_bronze
    from urban_analytics.context import build_context
    from urban_analytics.silver import run_silver

    fixtures = tmp_path / "http"
    fixtures.mkdir()
    url = "https://data.cityofnewyork.us/resource/7ym2-wayt.json"
    rows = [{"segmentid": str(s), "vol": str(v), "yr": "2025", "m": "1", "d": "2", "hh": str(h), "boro": "Manhattan"}
            for s in range(3) for h in range(24) for v in [h * 10 + s]]
    rows.append(dict(rows[0]))           # duplicate
    rows.append({**rows[1], "vol": "-5"})  # invalid -> quarantine (and duplicate key of rows[1])
    index = []
    for i in range(0, len(rows), 50):
        (fixtures / f"p{i}.json").write_text(json.dumps(rows[i:i + 50]))
        index.append({"url": url, "params": {"$offset": i}, "file": f"p{i}.json"})
    (fixtures / "index.json").write_text(json.dumps(index))
    ext = tmp_path / "ext_conf"
    (ext / "sources").mkdir(parents=True)
    (ext / "sources" / "nyc_traffic_counts.yml").write_text(textwrap.dedent("""\
        name: nyc_traffic_counts
        domain: mobility
        ingestion:
          engine: notebook
          connector: rest_json
          incremental: {strategy: snapshot}
          options:
            url: "https://data.cityofnewyork.us/resource/7ym2-wayt.json"
            pagination: {type: offset, offset_param: "$offset", size_param: "$limit", size: 50}
        bronze:
          table: nyc_traffic_counts_raw
          schema: {segmentid: string, vol: double, yr: int, m: int, d: int, hh: int, boro: string}
        silver:
          table: traffic_counts
          columns:
            segment_id: {expr: segmentid, type: string}
            borough: {expr: boro, type: string}
            counted_at: {expr: "make_timestamp(yr, m, d, hh, 0, 0)", type: timestamp}
            volume: {expr: vol, type: double}
          rules:
            - {name: volume_non_negative, condition: "volume >= 0"}
          dedup: {keys: [segment_id, counted_at]}
          write_mode: merge
        """))
    lake_root = ctx.lake.root
    write_test_env(ext, lake_root, fixtures)
    ctx2 = build_context("test", spark=ctx.spark, extra_conf_dirs=[str(ext)], run_date="2025-06-15")
    assert run_bronze(ctx2, "nyc_traffic_counts")[0].rows == 74
    res = run_silver(ctx2, "nyc_traffic_counts")[0]
    assert res.status == "success" and res.rejected == 1 and res.rows == 72


@pytest.mark.postgres
def test_weather_sync_and_grafana_queries(e2e):
    dsn = os.environ.get("UA_TEST_PG_DSN")
    if not dsn:
        pytest.skip("set UA_TEST_PG_DSN to run against PostgreSQL/TimescaleDB")
    import psycopg

    from tests.integration.grafana_sql import dashboard_queries, expand
    from urban_analytics.integrations.weather_sync import SyncSettings, run_once

    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute("DROP VIEW IF EXISTS weather_mobility_daily")
        c.execute("DROP TABLE IF EXISTS weather_mobility_hourly, sync_runs")
    first = run_once(SyncSettings(dsn=dsn, env="test"))
    assert first.rows_upserted > 10_000
    second = run_once(SyncSettings(dsn=dsn, env="test", overlap_hours=24))
    assert 0 < second.rows_read < first.rows_read                         # incremental window only
    with psycopg.connect(dsn) as c:
        assert c.execute("SELECT count(DISTINCT borough) FROM weather_mobility_hourly").fetchone()[0] == 5
        for _title, sql in dashboard_queries():
            c.execute(expand(sql)).fetchall()                               # every panel query is valid
