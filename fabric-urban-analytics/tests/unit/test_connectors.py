import datetime as dt
import json
from pathlib import Path

from urban_analytics.connectors import IngestWindow, get_connector_class, registered_connectors
from urban_analytics.connectors.base import flatten, get_path


def test_builtin_connectors_registered():
    assert {"http_file", "rest_json", "openaq_v3"} <= set(registered_connectors())


def test_window_chunks_and_months():
    w = IngestWindow(dt.date(2025, 1, 30), dt.date(2025, 3, 2))
    assert w.months() == [(2025, 1), (2025, 2), (2025, 3)]
    chunks = w.chunks(15)
    assert chunks[0] == IngestWindow(dt.date(2025, 1, 30), dt.date(2025, 2, 13))
    assert chunks[-1].end == dt.date(2025, 3, 2)
    assert sum((c.end - c.start).days + 1 for c in chunks) == (w.end - w.start).days + 1


def test_helpers():
    assert get_path([{"pages": 3}, [1]], "0.pages") == 3
    assert get_path({"a": {"b": 1}}, "a.b") == 1
    assert flatten({"a": {"b": 1, "c": {"d": 2}}, "l": [1]}) == {"a_b": 1, "a_c_d": 2, "l": "[1]"}


def _source(cfg, name):
    return cfg.sources[name]


def test_worldbank_rest_json_pagination(fake_ctx, fake_http):
    base = "https://api.worldbank.org/v2/country/{c}/indicator/{i}"
    routes = {}
    for c in ["USA", "EMU", "GBR", "JPN", "CHN"]:
        for i in ["NY.GDP.MKTP.CD", "NY.GDP.PCAP.CD"]:
            for page in (1, 2):
                routes[(base.format(c=c, i=i), (("page", page),))] = [
                    {"page": page, "pages": 2}, [{"indicator": {"id": i, "value": "x"}, "country": {"id": c, "value": c},
                                                  "countryiso3code": c, "date": str(2020 + page), "value": 1.0}]]
    http = fake_http(routes)
    ctx = fake_ctx(http)
    conn = get_connector_class("rest_json")(_source(ctx.cfg, "worldbank_gdp"), ctx)
    batches = conn.fetch(IngestWindow(dt.date(2025, 3, 1), dt.date(2025, 3, 31)))
    assert len(batches) == 1 and batches[0].record_count == 20  # 10 series x 2 pages
    assert len(http.calls) == 20
    assert http.calls[0][1]["date"] == "2000:2025" and http.calls[0][1]["per_page"] == 1000
    rec = json.loads(Path(batches[0].files[0]).read_text().splitlines()[0])
    assert rec["indicator_id"] == "NY.GDP.MKTP.CD" and rec["countryiso3code"] == "USA"


def test_open_meteo_columnar_with_iteration(fake_ctx, fake_http):
    url = "https://archive-api.open-meteo.com/v1/archive"
    payload = {"latitude": 40.7, "longitude": -74.0, "elevation": 10, "timezone": "America/New_York",
               "hourly": {"time": ["2025-01-01T00:00", "2025-01-01T01:00"], "temperature_2m": [1.5, 1.0]}}
    http = fake_http({(url, ()): payload})
    ctx = fake_ctx(http)
    conn = get_connector_class("rest_json")(_source(ctx.cfg, "weather_open_meteo"), ctx)
    batches = conn.fetch(IngestWindow(dt.date(2025, 1, 1), dt.date(2025, 1, 2)))
    assert batches[0].record_count == 10            # 5 boroughs x 2 hours
    assert batches[0].watermark == "2025-01-01T01:00"
    lines = [json.loads(x) for f in batches[0].files for x in Path(f).read_text().splitlines()]
    assert {r["borough"] for r in lines} == {"Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"}
    assert lines[0]["temperature_2m"] == 1.5 and lines[0]["latitude"] == 40.7
    assert http.calls[0][1]["latitude"] == "40.7831" and http.calls[0][1]["timezone"] == "America/New_York"


def test_openaq_two_step_and_secret_header(fake_ctx, fake_http):
    base = "https://api.openaq.org/v3"
    loc = {"id": 1, "name": "Station", "coordinates": {"latitude": 40.7, "longitude": -73.9}, "country": {"code": "US"},
           "sensors": [{"id": 11, "parameter": {"name": "pm25", "units": "µg/m³"}},
                       {"id": 12, "parameter": {"name": "co", "units": "ppm"}}]}
    m = {"value": 9.5, "period": {"label": "1hour", "datetimeFrom": {"utc": "2025-01-01T05:00:00Z", "local": "2025-01-01T00:00:00-05:00"},
                                  "datetimeTo": {"utc": "2025-01-01T06:00:00Z"}}, "coverage": {"percentComplete": 100}}
    http = fake_http({(f"{base}/locations", (("page", 1),)): {"results": [loc]},
                      (f"{base}/sensors/11/hours", (("page", 1),)): {"results": [m]}})
    ctx = fake_ctx(http, secrets={"openaq_api_key": {"default": "s3cr3t"}})
    conn = get_connector_class("openaq_v3")(_source(ctx.cfg, "openaq_air_quality"), ctx)
    batches = conn.fetch(IngestWindow(dt.date(2025, 1, 1), dt.date(2025, 1, 3)))
    assert batches[0].record_count == 1
    assert not any("/sensors/12/" in c[0] for c in http.calls)           # CO sensor filtered out
    assert all(c[2].get("X-API-Key") == "s3cr3t" for c in http.calls)
    rec = json.loads(Path(batches[0].files[0]).read_text())
    assert rec["parameter"] == "pm25" and rec["datetime_from_local"].startswith("2025-01-01T00:00")


def test_http_file_skips_unpublished_months(fake_ctx, fake_http):
    url = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet"
    http = fake_http({(url, ()): b"PAR1fake"})
    ctx = fake_ctx(http, params={"force": True})
    conn = get_connector_class("http_file")(_source(ctx.cfg, "nyc_taxi_yellow"), ctx)
    plan = conn.plan(IngestWindow(dt.date(2025, 1, 1), dt.date(2025, 2, 28)))
    assert [p["period"] for p in plan] == ["2025-01", "2025-02"]
    assert plan[0]["relative_url"] == "trip-data/yellow_tripdata_2025-01.parquet"
    batches = conn.fetch(IngestWindow(dt.date(2025, 1, 1), dt.date(2025, 2, 28)))
    assert [b.period for b in batches] == ["2025-01"]                      # Feb -> 404 -> skipped
    assert Path(batches[0].files[0]).read_bytes() == b"PAR1fake"
