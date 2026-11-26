"""Gold layer: dependency-ordered Spark SQL models (a tiny, dbt-like engine).

Models are declared in ``conf/gold/models.yml`` and implemented as Spark SQL files in
``conf/gold/sql``. SQL references other datasets with placeholders::

    {{ silver.taxi_trips }}   {{ gold.dim_date }}   {{ seed.borough_centroids.csv }}   {{ var.fx_quote }}

The engine resolves the placeholders to temporary views, runs models in topological order and
writes each result as a Delta table in the Gold lakehouse. The Fabric Warehouse star schema is
then loaded from these tables (see ``fabric/WH_Gold.Warehouse``).
"""

from __future__ import annotations

import datetime as dt
import logging
import re

from .bronze import LayerResult
from .config import ConfigError, GoldModel
from .ops import RunRecord, log_runs

log = logging.getLogger(__name__)

_REF_RE = re.compile(r"\{\{\s*(silver|gold|seed|var)\.([A-Za-z0-9_.]+)\s*\}\}")


def topological_order(models: list[GoldModel]) -> list[GoldModel]:
    by_name = {m.name: m for m in models}
    order: list[GoldModel] = []
    state: dict[str, int] = {}

    def visit(name: str, stack: list[str]) -> None:
        if state.get(name) == 2:
            return
        if state.get(name) == 1:
            raise ConfigError("Cycle in gold model dependencies: " + " -> ".join([*stack, name]))
        state[name] = 1
        for dep in by_name[name].depends_on:
            layer, _, table = dep.partition(".")
            if layer == "gold" and table in by_name:
                visit(table, [*stack, name])
        state[name] = 2
        order.append(by_name[name])

    for m in models:
        visit(m.name, [])
    return order


def select_models(cfg, models="all", sources=None) -> list[GoldModel]:
    """Select models by name list, or all models (transitively) depending on the given sources."""
    ordered = topological_order(cfg.gold_models)
    if sources not in (None, "", "all"):
        silver = {f"silver.{s.silver_table}" for s in cfg.select_sources(sources)}
        selected: set[str] = set()
        for m in ordered:  # topological -> parents are decided before children
            if any(d in silver or (d.startswith("gold.") and d[5:] in selected) for d in m.depends_on):
                selected.add(m.name)
        return [m for m in ordered if m.name in selected]
    if models in (None, "", "all"):
        return ordered
    wanted = set(models if isinstance(models, list) else [x.strip() for x in str(models).split(",")])
    unknown = wanted - {m.name for m in ordered}
    if unknown:
        raise ConfigError(f"Unknown gold models: {sorted(unknown)}")
    return [m for m in ordered if m.name in wanted]


def render_sql(ctx, sql: str) -> tuple[str, list[tuple[str, str]]]:
    """Replace ``{{ layer.name }}`` placeholders. Returns (sql, [(layer, name), ...])."""
    refs: list[tuple[str, str]] = []

    def repl(m: re.Match) -> str:
        layer, name = m.group(1), m.group(2)
        if layer == "var":
            value = ctx.var(name)
            if value is None:
                raise ConfigError(f"SQL variable '{name}' is not defined in the environment config")
            return str(value)
        refs.append((layer, name))
        return f"{layer}__{name.replace('.', '_')}"

    return _REF_RE.sub(repl, sql), refs


def _register_view(ctx, layer: str, name: str) -> None:
    view = f"{layer}__{name.replace('.', '_')}"
    if layer == "seed":
        # seeds are small, version-controlled CSVs shipped inside the wheel: read on the driver
        import csv

        with open(ctx.cfg.seed_path(name), encoding="utf-8", newline="") as fh:
            rows = list(csv.DictReader(fh))
        df = ctx.spark.createDataFrame(rows)
        for col in df.columns:  # numeric-looking seed columns become doubles
            if rows and all(_is_number(r[col]) for r in rows):
                df = df.withColumn(col, df[col].cast("double"))
    else:
        df = ctx.lake.read_table(ctx.spark, layer, name)
    df.createOrReplaceTempView(view)


def _is_number(v: str) -> bool:
    try:
        float(v)
        return True
    except (TypeError, ValueError):
        return False


def build_model(ctx, model: GoldModel) -> int:
    sql, refs = render_sql(ctx, ctx.cfg.gold_sql_path(model).read_text(encoding="utf-8"))
    for layer, name in refs:
        _register_view(ctx, layer, name)
    df = ctx.spark.sql(sql)
    if model.columns:  # enforce declared output contract (order + types)
        from pyspark.sql import functions as F

        missing = set(model.columns) - set(df.columns)
        if missing:
            raise ConfigError(f"gold model '{model.name}' is missing declared columns {sorted(missing)}")
        df = df.select(*[F.col(c).cast(t).alias(c) for c, t in model.columns.items()])
    ctx.lake.write_table(df, "gold", model.name, mode=model.write_mode, partition_columns=model.partition_by)
    return ctx.lake.read_table(ctx.spark, "gold", model.name).count()


def run_gold(ctx, models="all", sources=None, fail_fast: bool = True) -> list[LayerResult]:
    results = []
    failed: set[str] = set()
    for model in select_models(ctx.cfg, models, sources):
        started = dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)
        if any(d.startswith("gold.") and d[5:] in failed for d in model.depends_on):
            results.append(LayerResult(model.name, "gold", "skipped", message="upstream model failed"))
            failed.add(model.name)
            continue
        try:
            rows = build_model(ctx, model)
            log_runs(ctx, [RunRecord(ctx.run_id, model.name, "gold", f"gold_{ctx.run_id}", rows_out=rows,
                                     started_at=started)])
            results.append(LayerResult(model.name, "gold", "success", 1, rows))
            log.info("gold model %s -> %s rows", model.name, rows)
        except Exception as exc:
            log.exception("gold model %s failed", model.name)
            failed.add(model.name)
            results.append(LayerResult(model.name, "gold", "failed", message=repr(exc)))
            if fail_fast:
                raise
    return results
