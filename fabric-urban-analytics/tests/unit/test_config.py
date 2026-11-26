import textwrap

import pytest

from urban_analytics.config import ConfigError, load_config, validate_config


@pytest.mark.parametrize("env", ["local", "dev", "prod"])
def test_all_environments_are_valid(env):
    cfg = load_config(env)
    assert validate_config(cfg) == []
    assert {"nyc_taxi_yellow", "openaq_air_quality", "worldbank_gdp", "ecb_fx", "weather_open_meteo"} <= set(cfg.sources)


def test_engines_follow_spec_and_local_override():
    dev = load_config("dev")
    assert dev.sources["openaq_air_quality"].engine == "dataflow"      # spec: Dataflow Gen2 for APIs
    assert dev.sources["worldbank_gdp"].engine == "dataflow"
    assert dev.sources["ecb_fx"].engine == "dataflow"
    assert dev.sources["nyc_taxi_yellow"].engine == "pipeline"         # spec: pipeline for file copy
    local = load_config("local")
    assert local.sources["openaq_air_quality"].engine == "notebook"    # no dataflows locally


def test_selectors():
    cfg = load_config("local")
    assert [s.name for s in cfg.select_sources("tag:hourly")] == ["openaq_air_quality", "weather_open_meteo"]
    assert {s.name for s in cfg.select_sources("domain:economy")} == {"ecb_fx", "worldbank_gdp"}
    assert [s.name for s in cfg.select_sources("ecb_fx, nyc_taxi_zones")] == ["ecb_fx", "nyc_taxi_zones"]
    with pytest.raises(ConfigError):
        cfg.select_sources("does_not_exist")


NEW_SOURCE = textwrap.dedent("""\
    name: nyc_traffic_counts
    description: Automated traffic volume counts (example of onboarding a dataset with YAML only)
    domain: mobility
    ingestion:
      engine: notebook
      connector: rest_json
      tags: [daily]
      options:
        url: "https://data.cityofnewyork.us/resource/7ym2-wayt.json"
        params: {"$where": "yr >= 2024", "$limit": 50000}
        pagination: {type: offset, offset_param: "$offset", size: 50000}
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
    quality:
      silver:
        - expect_column_values_to_not_be_null: {column: counted_at, severity: critical}
    """)


def test_new_source_can_be_added_with_yaml_only(tmp_path, monkeypatch):
    """Extendability: a new dataset is onboarded by dropping a YAML file into an extra conf dir."""
    (tmp_path / "sources").mkdir()
    (tmp_path / "sources" / "nyc_traffic_counts.yml").write_text(NEW_SOURCE)
    monkeypatch.setenv("UA_EXTRA_CONF_DIRS", str(tmp_path))
    cfg = load_config("dev")
    assert "nyc_traffic_counts" in cfg.sources
    assert cfg.sources["nyc_traffic_counts"].silver_table == "traffic_counts"
    assert "nyc_traffic_counts" in [s.name for s in cfg.select_sources("tag:daily")]

    from urban_analytics.quality import collect_targets

    assert [t.table for t in collect_targets(cfg, "nyc_traffic_counts")] == ["traffic_counts"]


def test_layered_override_of_existing_source(tmp_path, monkeypatch):
    (tmp_path / "sources").mkdir()
    (tmp_path / "sources" / "weather_open_meteo.yml").write_text("name: weather_open_meteo\nenabled: false\n")
    monkeypatch.setenv("UA_EXTRA_CONF_DIRS", str(tmp_path))
    cfg = load_config("local")
    assert not cfg.sources["weather_open_meteo"].enabled
    assert cfg.sources["weather_open_meteo"].silver_table == "weather_hourly"  # rest inherited


def test_validation_catches_mistakes(tmp_path, monkeypatch):
    bad = NEW_SOURCE.replace("connector: rest_json", "connector: nope").replace("type: double}", "type: dbl}")
    bad = bad.replace("table: traffic_counts", "table: taxi_trips")  # clashes with an existing silver table
    (tmp_path / "sources").mkdir()
    (tmp_path / "sources" / "bad.yml").write_text(bad)
    monkeypatch.setenv("UA_EXTRA_CONF_DIRS", str(tmp_path))
    with pytest.raises(ConfigError) as exc:
        load_config("local")
    msg = str(exc.value)
    assert "unknown connector 'nope'" in msg
    assert "unsupported type 'dbl'" in msg
    assert "silver table 'taxi_trips' already used" in msg
