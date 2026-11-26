"""High-level entry points used by the Fabric notebooks, the CLI and tests."""

from __future__ import annotations

import logging
from typing import Any

from .bronze import LayerResult, run_bronze
from .gold import run_gold
from .silver import run_silver

log = logging.getLogger(__name__)

LAYERS = ("bronze", "silver", "quality", "gold", "quality_gold")


def summarize(results: list[LayerResult]) -> str:
    lines = [f"{'layer':<8} {'object':<34} {'status':<12} {'batches':>7} {'rows':>10} {'rejected':>9}  message"]
    for r in results:
        lines.append(f"{r.layer:<8} {r.source:<34} {r.status:<12} {r.batches:>7} {r.rows:>10} {r.rejected:>9}  {r.message[:70]}")
    return "\n".join(lines)


def run(ctx, layers: str | list[str] = "bronze,silver,quality,gold", sources: str = "all",
        models: str = "all", fail_on_error: bool = True) -> dict[str, Any]:
    """Run selected layers for selected sources. Gold models are narrowed to those affected by the sources."""
    if isinstance(layers, str):
        layers = [x.strip() for x in layers.split(",") if x.strip()]
    results: list[LayerResult] = []
    report = None
    if "bronze" in layers:
        results += run_bronze(ctx, sources)
    if "silver" in layers:
        results += run_silver(ctx, sources)
    if "quality" in layers:
        from .quality import run_quality_spark

        tables = ",".join(s.silver_table for s in ctx.cfg.select_sources(sources))
        report = run_quality_spark(ctx, tables=tables or None)
        if report.has_critical_failures and ctx.cfg.quality.get("defaults", {}).get("fail_on") == "critical":
            results.append(LayerResult("data_quality", "quality", "failed", message=report.status))
        else:
            results.append(LayerResult("data_quality", "quality", "success",
                                       message=f"{report.passed}/{report.total} passed ({report.status})"))
    if "gold" in layers:
        gold_sources = None if sources in ("all", "", None) else sources
        if models != "all":
            gold_sources = None
        results += run_gold(ctx, models=models, sources=gold_sources, fail_fast=False)
    if "quality_gold" in layers:
        from .quality import run_quality_spark

        report = run_quality_spark(ctx, tables="gold")
        results.append(LayerResult("data_quality_gold", "quality",
                                   "failed" if report.has_critical_failures else "success", message=report.status))
    text = summarize(results)
    log.info("\n%s", text)
    failed = [r for r in results if r.status == "failed"]
    if failed and fail_on_error:
        raise RuntimeError(f"{len(failed)} step(s) failed:\n{text}")
    return {"results": results, "summary": text, "dq_report": report}
