"""Operational metadata: an append-only run log (``LH_Bronze/Tables/ops_run_log``).

It drives incremental processing:
* bronze: which periods / watermarks a source has already ingested,
* silver: which bronze batches have not been processed yet,
and it doubles as an audit trail for governance (who loaded what, when, how many rows).
"""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass
from typing import Any

OPS_LAYER = "bronze"
RUN_LOG = "ops_run_log"

RUN_LOG_SCHEMA = (
    "run_id string, source string, layer string, batch_id string, period string, status string, "
    "rows_in bigint, rows_out bigint, rows_rejected bigint, watermark string, message string, "
    "started_at timestamp, finished_at timestamp"
)


@dataclass
class RunRecord:
    run_id: str
    source: str
    layer: str
    batch_id: str
    period: str | None = None
    status: str = "success"
    rows_in: int | None = None
    rows_out: int | None = None
    rows_rejected: int | None = None
    watermark: str | None = None
    message: str | None = None
    started_at: dt.datetime | None = None
    finished_at: dt.datetime | None = None


def log_runs(ctx, records: list[RunRecord]) -> None:
    if not records:
        return
    now = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    rows = []
    for r in records:
        rows.append((r.run_id, r.source, r.layer, r.batch_id, r.period, r.status, r.rows_in, r.rows_out,
                     r.rows_rejected, r.watermark, (r.message or "")[:2000], r.started_at or now,
                     r.finished_at or now))
    df = ctx.spark.createDataFrame(rows, RUN_LOG_SCHEMA)
    ctx.lake.write_table(df, OPS_LAYER, RUN_LOG, mode="append")


def _log_df(ctx):
    if not ctx.lake.table_exists(ctx.spark, OPS_LAYER, RUN_LOG):
        return None
    return ctx.lake.read_table(ctx.spark, OPS_LAYER, RUN_LOG)


def loaded_periods(ctx, source: str) -> set[str]:
    df = _log_df(ctx)
    if df is None:
        return set()
    rows = (df.where(f"source = '{source}' AND layer = 'bronze' AND status = 'success' AND period IS NOT NULL")
            .select("period").distinct().collect())
    return {r.period for r in rows}


def last_watermark(ctx, source: str) -> str | None:
    df = _log_df(ctx)
    if df is None:
        return None
    row = (df.where(f"source = '{source}' AND layer = 'bronze' AND status = 'success'")
           .agg({"watermark": "max"}).collect())
    return row[0][0] if row else None


def pending_batches(ctx, source: str) -> list[dict[str, Any]]:
    """Bronze batches that silver has not processed successfully yet."""
    df = _log_df(ctx)
    if df is None:
        return []
    bronze = df.where(f"source = '{source}' AND layer = 'bronze' AND status = 'success'")
    silver = df.where(f"source = '{source}' AND layer = 'silver' AND status = 'success'").select("batch_id")
    rows = bronze.join(silver, "batch_id", "left_anti").select("batch_id", "period").distinct().collect()
    return [{"batch_id": r.batch_id, "period": r.period} for r in rows]


def recent_runs(ctx, limit: int = 50):
    df = _log_df(ctx)
    if df is None:
        return []
    return df.orderBy("finished_at", ascending=False).limit(limit).collect()
