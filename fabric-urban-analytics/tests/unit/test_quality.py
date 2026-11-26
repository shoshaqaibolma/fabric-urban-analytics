import pandas as pd
import pytest

from urban_analytics.config import load_config
from urban_analytics.quality import DQReport, collect_targets, validate_dataframe
from urban_analytics.quality.report import ExpectationOutcome, TableResult
from urban_analytics.quality.suites import DQTarget, build_expectation, class_name


def test_class_name_mapping():
    assert class_name("expect_column_values_to_not_be_null") == "ExpectColumnValuesToNotBeNull"
    assert class_name("expect_column_pair_values_a_to_be_greater_than_b") == "ExpectColumnPairValuesAToBeGreaterThanB"


def test_every_configured_expectation_builds():
    cfg = load_config("local")
    targets = collect_targets(cfg)
    assert len(targets) >= 10
    for t in targets:
        for spec in t.expectations:
            exp = build_expectation(spec)
            assert exp.meta["severity"] in ("critical", "warning", "info")


def test_collect_targets_filters():
    cfg = load_config("local")
    assert {t.layer for t in collect_targets(cfg, "gold")} == {"gold"}
    assert [t.table for t in collect_targets(cfg, "taxi_trips")] == ["taxi_trips"]
    assert [t.table for t in collect_targets(cfg, "weather_open_meteo")] == ["weather_hourly"]  # by source name
    with pytest.raises(KeyError):
        collect_targets(cfg, "nope")


def test_pandas_validation_distributions_and_nulls():
    df = pd.DataFrame({"fare": [5.0, 10.0, 12.0, None, -3.0] * 20, "kind": ["a", "a", "b", "b", "z"] * 20})
    target = DQTarget("silver", "t", [
        {"expect_column_values_to_not_be_null": {"column": "fare", "severity": "critical"}},
        {"expect_column_values_to_be_between": {"column": "fare", "min_value": 0, "mostly": 0.7}},
        {"expect_column_mean_to_be_between": {"column": "fare", "min_value": 5, "max_value": 7}},
        {"expect_column_values_to_be_in_set": {"column": "kind", "value_set": ["a", "b"]}},
        {"expect_column_mean_to_be_between": {"column": "fare", "min_value": 8, "max_value": 12,
                                              "row_condition": 'col("kind")=="b"'}},
    ])
    res = validate_dataframe(df, target, "pandas")
    ok = {o.expectation + str(o.kwargs.get("row_condition", "")): o.success for o in res.outcomes}
    assert res.status == "FAILED" and len(res.critical_failures) == 1
    assert ok["expect_column_values_to_not_be_null"] is False
    assert ok["expect_column_values_to_be_between"] is True           # 80% >= 0 satisfies mostly=0.7
    assert ok["expect_column_mean_to_be_between"] is True               # mean of non-null = 6.0
    assert ok["expect_column_values_to_be_in_set"] is False
    assert any(o.kwargs.get("row_condition") and o.success for o in res.outcomes)  # mean(fare | kind=b) = 12


def test_report_rendering_and_roundtrip():
    outcomes = [ExpectationOutcome("expect_column_values_to_not_be_null", "x", False, "critical", {"column": "x"},
                                   unexpected_percent=12.5, sample_unexpected=[None]),
                ExpectationOutcome("expect_column_mean_to_be_between", "y", True, "warning", {"column": "y"}, 3.2)]
    rep = DQReport("r1", "test", "pandas", "2025-01-01T00:00:00Z", "2025-01-01T00:01:00Z",
                   [TableResult("t", "silver", 100, "full table", outcomes)] * 40)
    msg = rep.to_telegram_html()
    assert rep.status == "FAILED" and "❌" in msg and len(msg) <= 4000
    html = rep.to_html()
    assert "<!doctype html>" in html and "prefers-color-scheme" in html
    again = DQReport.from_dict(rep.to_dict())
    assert again.total == rep.total and again.passed == rep.passed
    rows = rep.to_records()
    assert len(rows) == 80 and {"run_id", "table_name", "success", "severity"} <= set(rows[0])
