"""Run data quality suites.

* :func:`run_quality_spark` - inside Fabric (NB_50_Data_Quality) / local Spark; writes results to
  ``LH_Gold/Tables/ops_dq_results`` and JSON+HTML reports to ``LH_Gold/Files/dq_reports/``.
* :func:`run_quality_pandas` - outside Fabric (Telegram bot); reads Delta tables with ``deltalake``.

Both share :func:`collect_targets`, so a check defined once in YAML runs everywhere.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

from ..config import ProjectConfig
from .report import DQReport, TableResult, now_iso
from .suites import DQTarget, validate_dataframe

log = logging.getLogger(__name__)

DQ_RESULTS_TABLE = "ops_dq_results"
DQ_RESULTS_SCHEMA = (
    "run_id string, environment string, engine string, validated_at string, layer string, table_name string, "
    "rows_validated bigint, expectation string, column_name string, severity string, success boolean, "
    "observed_value string, unexpected_percent double, details string"
)


def collect_targets(cfg: ProjectConfig, tables: str | list[str] | None = None) -> list[DQTarget]:
    """All configured suites, optionally filtered by ``table``, ``layer.table``, source name or layer."""
    scopes = cfg.quality.get("scopes", {}) or {}
    targets: list[DQTarget] = []
    for s in cfg.enabled_sources():
        for layer, exps in (s.quality or {}).items():
            table = s.bronze_table if layer == "bronze" else s.silver_table
            targets.append(DQTarget(layer, table, exps, scopes.get(table), source=s.name))
    for name, exps in (cfg.quality.get("gold") or {}).items():
        targets.append(DQTarget("gold", name, exps, scopes.get(name)))

    if tables in (None, "", "all", ["all"]):
        return targets
    wanted = tables if isinstance(tables, list) else [t.strip() for t in str(tables).split(",") if t.strip()]
    out = [t for t in targets
           if any(w in (t.table, t.key, t.source, t.layer) for w in wanted)]
    if not out:
        known = ", ".join(sorted({t.table for t in targets}))
        raise KeyError(f"No data quality suite matches {wanted}. Known tables: {known}")
    return out


def _settings(cfg: ProjectConfig) -> dict[str, Any]:
    return {"recent_days": 62, "max_rows": 3_000_000, "fail_on": "critical", **(cfg.quality.get("defaults") or {})}


# --------------------------------------------------------------------------------------
# Spark engine
# --------------------------------------------------------------------------------------
def _scope_spark(df, target: DQTarget, recent_days: int | None):
    from pyspark.sql import functions as F

    if not target.date_column or not recent_days or target.date_column not in df.columns:
        return df, "full table"
    max_d = df.agg(F.max(F.to_date(F.col(target.date_column)))).collect()[0][0]
    if max_d is None:
        return df, "full table (empty)"
    import datetime as dt

    start = max_d - dt.timedelta(days=int(recent_days) - 1)
    return df.where(F.to_date(F.col(target.date_column)) >= F.lit(start)), f"{start}..{max_d}"


def run_quality_spark(ctx, tables=None, write_results: bool = True, raise_on_failure: bool = False) -> DQReport:
    settings = _settings(ctx.cfg)
    report = DQReport(ctx.run_id, ctx.cfg.env.name, "spark", now_iso())
    for target in collect_targets(ctx.cfg, tables):
        try:
            if not ctx.lake.table_exists(ctx.spark, target.layer, target.table):
                report.tables.append(TableResult(target.table, target.layer, 0, "-", [],
                                                 error="table does not exist"))
                continue
            df = ctx.lake.read_table(ctx.spark, target.layer, target.table)
            df, scope = _scope_spark(df, target, ctx.params.get("recent_days", settings["recent_days"]))
            df = df.cache()
            rows = df.count()
            report.tables.append(validate_dataframe(df, target, "spark", rows=rows, scope=scope))
            df.unpersist()
        except Exception as exc:  # one broken table must not hide the others
            log.exception("DQ failed for %s", target.key)
            report.tables.append(TableResult(target.table, target.layer, 0, "-", [], error=repr(exc)[:1000]))
    report.finished_at = now_iso()
    if write_results:
        persist_report_spark(ctx, report)
    log.info("DQ %s: %s/%s expectations passed", report.status, report.passed, report.total)
    if raise_on_failure and report.has_critical_failures:
        raise DataQualityError(report)
    return report


def persist_report_spark(ctx, report: DQReport) -> dict[str, str]:
    records = report.to_records()
    if records:
        df = ctx.spark.createDataFrame([tuple(r.values()) for r in records], DQ_RESULTS_SCHEMA)
        ctx.lake.write_table(df, "gold", DQ_RESULTS_TABLE, mode="append")
    stamp = report.started_at.replace("-", "").replace(":", "")
    base = ctx.lake.file_path("gold", f"dq_reports/{stamp}_{report.run_id}")
    paths = {"json": ctx.lake.write_text(f"{base}.json", report.to_json()),
             "html": ctx.lake.write_text(f"{base}.html", report.to_html())}
    ctx.lake.write_text(ctx.lake.file_path("gold", "dq_reports/latest.json"), report.to_json())
    return paths


class DataQualityError(RuntimeError):
    def __init__(self, report: DQReport):
        failing = [f"{t.layer}.{t.table}: {', '.join(o.label for o in t.critical_failures) or t.error}"
                   for t in report.tables if t.critical_failures or t.error]
        super().__init__("Critical data quality failures:\n" + "\n".join(failing))
        self.report = report


# --------------------------------------------------------------------------------------
# pandas engine (external consumers, e.g. the Telegram bot)
# --------------------------------------------------------------------------------------
TableLoader = Callable[[DQTarget, int | None, int], "tuple[Any, str]"]


def run_quality_pandas(cfg: ProjectConfig, loader: TableLoader, tables=None, run_id: str = "",
                       progress: Callable[[str], None] | None = None) -> DQReport:
    """``loader(target, recent_days, max_rows) -> (pandas_df, scope_text)``."""
    import uuid

    settings = _settings(cfg)
    report = DQReport(run_id or uuid.uuid4().hex[:12], cfg.env.name, "pandas", now_iso())
    for target in collect_targets(cfg, tables):
        if progress:
            progress(target.key)
        try:
            df, scope = loader(target, settings["recent_days"], settings["max_rows"])
            report.tables.append(validate_dataframe(df, target, "pandas", rows=len(df), scope=scope))
        except Exception as exc:
            log.exception("DQ failed for %s", target.key)
            report.tables.append(TableResult(target.table, target.layer, 0, "-", [], error=repr(exc)[:1000]))
    report.finished_at = now_iso()
    return report
