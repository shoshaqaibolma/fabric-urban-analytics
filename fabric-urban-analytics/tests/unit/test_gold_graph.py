import pytest

from urban_analytics.config import ConfigError, GoldModel, load_config
from urban_analytics.gold import render_sql, select_models, topological_order


def test_models_ordered_by_dependencies():
    cfg = load_config("local")
    order = [m.name for m in topological_order(cfg.gold_models)]
    for m in cfg.gold_models:
        for d in m.depends_on:
            if d.startswith("gold."):
                assert order.index(d[5:]) < order.index(m.name)


def test_cycle_detected():
    with pytest.raises(ConfigError, match="Cycle"):
        topological_order([GoldModel("a", "a.sql", ["gold.b"]), GoldModel("b", "b.sql", ["gold.a"])])


def test_select_models_by_source_includes_downstream():
    cfg = load_config("local")
    names = [m.name for m in select_models(cfg, sources="weather_open_meteo")]
    assert names == ["fact_weather_daily", "mart_mobility_air_quality_daily", "mart_weather_mobility_hourly"]
    fx = [m.name for m in select_models(cfg, sources="ecb_fx")]
    assert fx[0] == "dim_fx" and "mart_revenue_fx_monthly" in fx and "fact_taxi_daily" in fx


def test_render_sql_placeholders():
    from types import SimpleNamespace

    ctx = SimpleNamespace(var=lambda n: {"home_country_iso3": "USA"}.get(n))
    sql, refs = render_sql(ctx, "SELECT * FROM {{ silver.taxi_trips }} t JOIN {{gold.dim_date}} d "
                                "WHERE c = '{{ var.home_country_iso3 }}'")
    assert sql == "SELECT * FROM silver__taxi_trips t JOIN gold__dim_date d WHERE c = 'USA'"
    assert refs == [("silver", "taxi_trips"), ("gold", "dim_date")]
