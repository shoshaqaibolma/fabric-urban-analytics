"""Silver layer: a declarative transformation engine.

For each source the YAML ``silver`` block describes, in order:

1. ``pre_transform``    optional Python hook ``module:function(df, ctx, source) -> df``
2. ``columns``          target column -> {expr: Spark SQL expression, type: cast type}
3. ``surrogate_key``    deterministic SHA-256 key over a column list (for sources without IDs)
4. ``datetime_enrich``  derived date/time attributes (date, date_key, hour, dow, weekend, year_month)
5. ``rules``            row-level validation rules; failing rows go to ``<table>_quarantine``
6. ``dedup``            keep one row per key (latest by ``order_by``)
7. ``post_transform``   optional Python hook
8. write with ``write_mode`` (merge | replace_partition | overwrite | append)

Processing is incremental: only bronze batches not yet processed (according to the run log) are
read, unless ``full_refresh`` is requested or the source is landed by a Dataflow (full read).
"""

from __future__ import annotations

import datetime as dt
import importlib
import logging
from typing import Any

from .bronze import LayerResult
from .config import SourceConfig
from .ops import RunRecord, log_runs, pending_batches

log = logging.getLogger(__name__)

LINEAGE_COLUMNS = ["_batch_id", "_source_period", "_ingested_at"]


def _hook(path: str):
    mod, attr = path.split(":", 1)
    return getattr(importlib.import_module(mod), attr)


def apply_columns(df, columns: dict[str, dict[str, Any]], keep_lineage: bool = True):
    from pyspark.sql import functions as F

    exprs = [F.expr(spec.get("expr", name)).cast(spec["type"]).alias(name) for name, spec in columns.items()]
    if keep_lineage:
        exprs += [F.col(c) for c in LINEAGE_COLUMNS if c in df.columns]
    return df.select(*exprs)


def add_surrogate_key(df, name: str, columns: list[str]):
    from pyspark.sql import functions as F

    parts = [F.coalesce(F.col(c).cast("string"), F.lit("∅")) for c in columns]
    return df.withColumn(name, F.sha2(F.concat_ws("||", *parts), 256))


def enrich_datetime(df, column: str, prefix: str):
    from pyspark.sql import functions as F

    c = F.col(column)
    return (df.withColumn(f"{prefix}_date", F.to_date(c))
              .withColumn(f"{prefix}_date_key", F.date_format(c, "yyyyMMdd").cast("int"))
              .withColumn(f"{prefix}_hour", F.hour(c))
              .withColumn(f"{prefix}_dow", ((F.dayofweek(c) + 5) % 7 + 1))  # ISO: Mon=1..Sun=7
              .withColumn(f"{prefix}_is_weekend", F.dayofweek(c).isin(1, 7))
              .withColumn(f"{prefix}_year_month", F.date_format(c, "yyyy-MM")))


def apply_rules(df, rules: list[dict[str, str]]):
    """Return (valid_df, rejected_df). Rejected rows carry ``_dq_failed_rules`` (array<string>)."""
    from pyspark.sql import functions as F

    if not rules:
        return df, None
    checks = [F.when(~F.coalesce(F.expr(r["condition"]), F.lit(False)), F.lit(r["name"])) for r in rules]
    flagged = df.withColumn("_dq_failed_rules", F.filter(F.array(*checks), lambda x: x.isNotNull()))
    valid = flagged.where(F.size("_dq_failed_rules") == 0).drop("_dq_failed_rules")
    rejected = flagged.where(F.size("_dq_failed_rules") > 0)
    return valid, rejected


def deduplicate(df, keys: list[str], order_by: str | None):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    order = [F.expr(o.strip()) if " " not in o.strip() else _order_expr(o) for o in (order_by or "").split(",") if o.strip()]
    if not order:
        return df.dropDuplicates(keys)
    w = Window.partitionBy(*keys).orderBy(*order)
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _order_expr(o: str):
    from pyspark.sql import functions as F

    col, direction = o.strip().rsplit(" ", 1)
    return F.col(col).desc_nulls_last() if direction.lower() == "desc" else F.col(col).asc_nulls_last()


def transform(df, ctx, source: SourceConfig):
    """Apply the declarative silver spec to a bronze dataframe. Returns (valid_df, rejected_df)."""
    spec = source.silver
    if spec.get("source_filter"):
        df = df.where(spec["source_filter"])
    if spec.get("pre_transform"):
        df = _hook(spec["pre_transform"])(df, ctx, source)
    if spec.get("columns"):
        df = apply_columns(df, spec["columns"], keep_lineage=True)
    if spec.get("surrogate_key"):
        sk = spec["surrogate_key"]
        df = add_surrogate_key(df, sk["name"], sk["columns"])
    for enrich in spec.get("datetime_enrich") or []:
        df = enrich_datetime(df, enrich["column"], enrich.get("prefix", enrich["column"]))
    df, rejected = apply_rules(df, spec.get("rules") or [])
    dedup = spec.get("dedup") or {}
    if dedup.get("keys"):
        df = deduplicate(df, dedup["keys"], dedup.get("order_by", "_ingested_at DESC"))
    if spec.get("post_transform"):
        df = _hook(spec["post_transform"])(df, ctx, source)
    return df, rejected


def run_source(ctx, source: SourceConfig) -> LayerResult:
    from pyspark.sql import functions as F

    spec = source.silver
    started = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
    if not ctx.lake.table_exists(ctx.spark, "bronze", source.bronze_table):
        return LayerResult(source.name, "silver", "skipped", message="bronze table does not exist yet")
    bronze = ctx.lake.read_table(ctx.spark, "bronze", source.bronze_table)

    full = bool(ctx.params.get("full_refresh")) or source.engine == "dataflow" or spec.get("always_full", False)
    batches: list[dict[str, Any]] = []
    if not full:
        batches = pending_batches(ctx, source.name)
        if not batches:
            return LayerResult(source.name, "silver", "no_new_data", message="no pending bronze batches")
        bronze = bronze.where(F.col("_batch_id").isin([b["batch_id"] for b in batches]))

    valid, rejected = transform(bronze, ctx, source)
    valid = valid.cache()
    rows = valid.count()

    n_rejected = 0
    if rejected is not None:
        rejected = rejected.withColumn("_rejected_run_id", F.lit(ctx.run_id)).cache()
        n_rejected = rejected.count()
        if n_rejected:
            ctx.lake.write_table(rejected, "silver", f"{source.silver_table}_quarantine", mode="append")
        rejected.unpersist()

    mode = spec.get("write_mode", "merge")
    parts = spec.get("partition_columns")
    replace_values = None
    if full and mode in ("replace_partition", "merge") and not spec.get("merge_on_full_refresh", False):
        mode = "overwrite"
    if mode == "replace_partition":
        replace_values = {c: [r[0] for r in valid.select(c).distinct().collect()] for c in parts}
        if not any(replace_values.values()):
            mode = "skip"
    merge_keys = spec.get("merge_keys") or (spec.get("dedup") or {}).get("keys")
    if mode != "skip":
        ctx.lake.write_table(valid, "silver", source.silver_table, mode=mode, partition_columns=parts,
                             merge_keys=merge_keys, replace_values=replace_values)
    valid.unpersist()

    batch_ids = [b["batch_id"] for b in batches] or [f"full_{ctx.run_id}"]
    log_runs(ctx, [RunRecord(ctx.run_id, source.name, "silver", b, rows_out=rows, rows_rejected=n_rejected,
                             message=f"mode={mode}", started_at=started) for b in batch_ids])
    log.info("%s: silver rows=%s rejected=%s mode=%s", source.name, rows, n_rejected, mode)
    return LayerResult(source.name, "silver", "success", len(batch_ids), rows, n_rejected, f"mode={mode}")


def run_silver(ctx, sources="all", fail_fast: bool = False) -> list[LayerResult]:
    results = []
    for source in ctx.cfg.select_sources(sources):
        try:
            results.append(run_source(ctx, source))
        except Exception as exc:
            log.exception("silver failed for %s", source.name)
            results.append(LayerResult(source.name, "silver", "failed", message=repr(exc)))
            if fail_fast:
                raise
    return results
