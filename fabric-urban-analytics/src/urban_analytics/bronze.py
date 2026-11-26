"""Bronze layer: acquire raw data (connectors) and load landed files into Bronze Delta tables.

Bronze tables keep the source content as-is (column names normalised to snake_case, types cast
to a declared *bronze contract* to absorb schema drift between files) plus lineage columns:

    _source, _batch_id, _source_period, _source_file, _ingested_at
"""

from __future__ import annotations

import datetime as dt
import logging
import re
from dataclasses import dataclass

from .config import SourceConfig
from .connectors import IngestWindow, LandedBatch, get_connector_class
from .ops import RunRecord, last_watermark, loaded_periods, log_runs

log = logging.getLogger(__name__)


@dataclass
class LayerResult:
    source: str
    layer: str
    status: str
    batches: int = 0
    rows: int = 0
    rejected: int = 0
    message: str = ""


def normalize_name(name: str) -> str:
    s = re.sub(r"(?<=[a-z0-9])(?=[A-Z][a-z])", "_", name.strip())
    return re.sub(r"[^0-9a-zA-Z]+", "_", s).strip("_").lower()


def _date(v) -> dt.date | None:
    if v in (None, ""):
        return None
    return v if isinstance(v, dt.date) else dt.date.fromisoformat(str(v)[:10])


def _minus_months(d: dt.date, months: int) -> dt.date:
    y, m = d.year, d.month - months
    while m <= 0:
        y, m = y - 1, m + 12
    return dt.date(y, m, 1)


def ingest_window(ctx, source: SourceConfig) -> IngestWindow:
    """Work out which period to ingest: explicit params > incremental watermark > defaults."""
    inc = source.ingestion.get("incremental", {}) or {}
    strategy = inc.get("strategy", "window")
    default_start = _date(ctx.var("start_date")) or dt.date(ctx.run_date.year, 1, 1)
    start = _date(ctx.params.get("start_date"))
    end = _date(ctx.params.get("end_date")) or _date(ctx.var("end_date")) or ctx.run_date
    end = min(end, ctx.run_date)

    if strategy == "monthly_files":
        lag = int(source.options.get("publication_lag_months", 0))
        latest = _minus_months(ctx.run_date, lag)
        end = min(end, dt.date(latest.year, latest.month, 28))
        start = start or default_start
    elif strategy == "snapshot":
        start = start or end
    else:  # rolling window from the last watermark with a look-back (late arriving data)
        if start is None:
            wm = last_watermark(ctx, source.name)
            lookback = int(inc.get("lookback_days", 3))
            start = (_date(wm) - dt.timedelta(days=lookback)) if wm else default_start
        max_days = inc.get("max_days_per_run")
        if max_days and (end - start).days > int(max_days):
            end = start + dt.timedelta(days=int(max_days))
    if start > end:
        start = end
    return IngestWindow(start, end)


_READERS = {
    "parquet": lambda spark, files: spark.read.option("mergeSchema", "true").parquet(*files),
    "csv": lambda spark, files: spark.read.option("header", "true").option("inferSchema", "false").csv(files),
    "json": lambda spark, files: spark.read.option("primitivesAsString", "true").json(files),
}


def read_landed(ctx, source: SourceConfig, batch: LandedBatch):
    from pyspark.sql import functions as F

    df = _READERS[batch.fmt](ctx.spark, batch.files)
    df = df.withColumn("_source_file", F.col("_metadata.file_path"))
    if source.bronze.get("normalize_column_names", True):
        df = df.toDF(*[c if c.startswith("_") else normalize_name(c) for c in df.columns])
    schema = source.bronze.get("schema") or {}
    for col, typ in schema.items():
        if col in df.columns:
            df = df.withColumn(col, F.col(col).cast(typ))
        else:  # contract column missing in this file (schema drift) -> typed NULL
            df = df.withColumn(col, F.lit(None).cast(typ))
    return (df.withColumn("_source", F.lit(source.name))
              .withColumn("_batch_id", F.lit(batch.batch_id))
              .withColumn("_source_period", F.lit(batch.period).cast("string"))
              .withColumn("_ingested_at", F.current_timestamp()))


def load_batch(ctx, source: SourceConfig, batch: LandedBatch) -> int:
    df = read_landed(ctx, source, batch)
    mode = source.bronze.get("write_mode", "append")
    replace = {"_source_period": [batch.period]} if mode == "replace_partition" else None
    if mode == "replace_partition" and batch.period is None:
        mode, replace = "append", None
    df = df.cache()
    rows = df.count()
    ctx.lake.write_table(df, "bronze", source.bronze_table, mode=mode,
                         partition_columns=source.bronze.get("partition_columns"), replace_values=replace)
    df.unpersist()
    return rows


def run_source(ctx, source: SourceConfig) -> LayerResult:
    started = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    if source.engine == "dataflow" and not ctx.params.get("force_notebook_engine"):
        msg = "landed by Dataflow Gen2 directly into the bronze table - nothing to do in the notebook"
        log.info("%s: %s", source.name, msg)
        return LayerResult(source.name, "bronze", "skipped", message=msg)

    connector = get_connector_class(source.connector)(source, ctx)
    if source.engine == "pipeline" and not ctx.params.get("force_notebook_engine"):
        batches = connector.discover(loaded_periods(ctx, source.name))
        window_txt = "files landed by pipeline"
    else:
        window = ingest_window(ctx, source)
        window_txt = f"{window.start}..{window.end}"
        batches = connector.fetch(window)

    records, total = [], 0
    for batch in batches:
        rows = load_batch(ctx, source, batch)
        total += rows
        records.append(RunRecord(ctx.run_id, source.name, "bronze", batch.batch_id, period=batch.period,
                                 rows_in=batch.record_count or rows, rows_out=rows, watermark=batch.watermark,
                                 message=window_txt, started_at=started))
        log.info("%s: loaded batch %s (%s rows)", source.name, batch.batch_id, rows)
    log_runs(ctx, records)
    status = "success" if batches else "no_new_data"
    return LayerResult(source.name, "bronze", status, len(batches), total, message=window_txt)


def plan_source(ctx, source_name: str) -> list[dict]:
    """Which files an external engine (Fabric pipeline Copy activity) should land for a source."""
    source = ctx.cfg.sources[source_name]
    connector = get_connector_class(source.connector)(source, ctx)
    if not hasattr(connector, "plan"):
        raise TypeError(f"connector '{source.connector}' does not support planning")
    return connector.plan(ingest_window(ctx, source))


def run_bronze(ctx, sources="all", fail_fast: bool = False) -> list[LayerResult]:
    results = []
    for source in ctx.cfg.select_sources(sources):
        try:
            results.append(run_source(ctx, source))
        except Exception as exc:
            log.exception("bronze failed for %s", source.name)
            log_runs(ctx, [RunRecord(ctx.run_id, source.name, "bronze", f"failed_{ctx.run_id}",
                                     status="failed", message=repr(exc))])
            results.append(LayerResult(source.name, "bronze", "failed", message=repr(exc)))
            if fail_fast:
                raise
    return results
