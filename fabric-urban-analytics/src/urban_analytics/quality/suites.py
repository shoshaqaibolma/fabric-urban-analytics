"""Build Great Expectations suites from YAML and run them on Spark or pandas dataframes.

Expectation spec (in ``conf/sources/*.yml`` -> ``quality.<layer>`` or ``conf/quality/settings.yml``)::

    - expect_column_values_to_be_between: {column: fare_amount, min_value: 0, max_value: 1000,
                                           mostly: 0.999, severity: critical}

* the key is any GX Core 1.x expectation (snake_case of the class name),
* the value holds its keyword arguments, plus our own ``severity`` (critical | warning | info)
  which is stored in the expectation ``meta`` and drives the pipeline gate / bot alerts.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any

from .report import ExpectationOutcome, TableResult

log = logging.getLogger(__name__)

_COL_REF = re.compile(r'col\(\s*["\']([^"\']+)["\']\s*\)')


@dataclass
class DQTarget:
    layer: str              # bronze | silver | gold
    table: str
    expectations: list[dict[str, Any]]
    date_column: str | None = None
    source: str | None = None

    @property
    def key(self) -> str:
        return f"{self.layer}.{self.table}"

    def columns(self) -> list[str]:
        """Columns referenced by the suite (lets readers load only what is needed)."""
        cols: list[str] = []
        for spec in self.expectations:
            kwargs = next(iter(spec.values())) or {}
            for k in ("column", "column_A", "column_B"):
                if kwargs.get(k):
                    cols.append(kwargs[k])
            cols.extend(kwargs.get("column_list") or [])
            cols.extend(_COL_REF.findall(str(kwargs.get("row_condition", ""))))
        if self.date_column:
            cols.append(self.date_column)
        return list(dict.fromkeys(cols))


def class_name(expectation: str) -> str:
    return "".join(p.capitalize() if p not in ("a", "b") else p.upper() for p in expectation.split("_"))


def build_expectation(spec: dict[str, Any]):
    import great_expectations.expectations as gxe

    name, kwargs = next(iter(spec.items()))
    kwargs = dict(kwargs or {})
    severity = kwargs.pop("severity", "warning")
    if "row_condition" in kwargs:
        kwargs.setdefault("condition_parser", "great_expectations")
    cls = getattr(gxe, class_name(name), None)
    if cls is None:
        raise ValueError(f"Unknown Great Expectations expectation '{name}' (class {class_name(name)})")
    return cls(**kwargs, meta={"severity": severity})


@dataclass
class _GX:
    context: Any
    datasources: dict[str, Any] = field(default_factory=dict)


_GX_STATE: _GX | None = None


def _gx() -> _GX:
    global _GX_STATE
    if _GX_STATE is None:
        import great_expectations as gx

        context = gx.get_context(mode="ephemeral")
        try:  # progress bars flood notebook / bot logs
            from great_expectations.data_context.types.base import ProgressBarsConfig

            context.variables.progress_bars = ProgressBarsConfig(globally=False, metric_calculations=False)
        except Exception:  # pragma: no cover - API differences between GX versions
            pass
        _GX_STATE = _GX(context)
    return _GX_STATE


def build_suite(target: DQTarget):
    import great_expectations as gx

    suite = gx.ExpectationSuite(name=f"{target.key}.suite")
    for spec in target.expectations:
        suite.add_expectation(build_expectation(spec))
    return suite


def validate_dataframe(df, target: DQTarget, engine: str, rows: int | None = None, scope: str = "full",
                       result_format: str = "SUMMARY") -> TableResult:
    """Validate a Spark (``engine='spark'``) or pandas (``engine='pandas'``) dataframe."""
    state = _gx()
    ctx = state.context
    if engine not in state.datasources:
        state.datasources[engine] = (ctx.data_sources.add_spark(name="spark") if engine == "spark"
                                     else ctx.data_sources.add_pandas(name="pandas"))
    ds = state.datasources[engine]
    asset_name = target.key.replace(".", "__")
    try:
        asset = ds.get_asset(asset_name)
    except (LookupError, KeyError, Exception):
        asset = ds.add_dataframe_asset(name=asset_name)
    try:
        batch_def = asset.get_batch_definition("whole")
    except (LookupError, KeyError, Exception):
        batch_def = asset.add_batch_definition_whole_dataframe("whole")

    try:
        suite = build_suite(target)
    except Exception as exc:
        return TableResult(target.table, target.layer, rows or 0, scope, [], error=f"suite build failed: {exc}")

    batch = batch_def.get_batch(batch_parameters={"dataframe": df})
    result = batch.validate(suite, result_format=result_format)
    outcomes = [_outcome(r) for r in result.results]
    if rows is None:
        rows = int(df.count()) if engine == "spark" else len(df)
    return TableResult(target.table, target.layer, rows, scope, outcomes)


def _outcome(r) -> ExpectationOutcome:
    cfg = r.expectation_config
    kwargs = {k: v for k, v in dict(cfg.kwargs).items() if k not in ("batch_id",)}
    res = dict(r.result or {})
    exc = r.exception_info or {}
    if isinstance(exc, dict) and "raised_exception" not in exc:  # keyed by metric id in GX 1.x
        exc = next((v for v in exc.values() if isinstance(v, dict) and v.get("raised_exception")), {})
    error = exc.get("exception_message") if isinstance(exc, dict) and exc.get("raised_exception") else None
    return ExpectationOutcome(
        expectation=cfg.type,
        column=kwargs.get("column"),
        success=bool(r.success),
        severity=(cfg.meta or {}).get("severity", "warning"),
        kwargs=_plain(kwargs),
        observed_value=_plain(res.get("observed_value")),
        unexpected_count=_plain(res.get("unexpected_count")),
        unexpected_percent=_plain(res.get("unexpected_percent")),
        sample_unexpected=_plain(list(res.get("partial_unexpected_list") or [])[:5]),
        error=error,
    )


def _plain(v: Any) -> Any:
    """Convert numpy / pandas / datetime values to JSON friendly Python values."""
    import datetime as dt
    import math

    if isinstance(v, dict):
        return {str(k): _plain(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_plain(x) for x in v]
    if hasattr(v, "item") and not isinstance(v, (str, bytes)):
        try:
            v = v.item()
        except Exception:
            v = str(v)
    if isinstance(v, float) and math.isnan(v):
        return None
    if isinstance(v, (dt.date, dt.datetime)):
        return v.isoformat()
    if v is not None and not isinstance(v, (str, int, float, bool)):
        return str(v)
    return v
