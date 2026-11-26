"""Data quality report model + renderers (JSON, Telegram HTML message, standalone HTML page)."""

from __future__ import annotations

import datetime as dt
import html
import json
from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass
class ExpectationOutcome:
    expectation: str
    column: str | None
    success: bool
    severity: str
    kwargs: dict[str, Any]
    observed_value: Any = None
    unexpected_count: int | None = None
    unexpected_percent: float | None = None
    sample_unexpected: list[Any] = field(default_factory=list)
    error: str | None = None

    @property
    def label(self) -> str:
        target = self.column or ",".join(self.kwargs.get("column_list", []) or [])
        if not target and self.kwargs.get("column_A"):
            target = f"{self.kwargs['column_A']} > {self.kwargs['column_B']}"
        return f"{self.expectation}({target})" if target else self.expectation

    def detail(self) -> str:
        parts = []
        if self.error:
            return f"error: {self.error}"
        if self.observed_value is not None:
            parts.append(f"observed={_fmt(self.observed_value)}")
        if self.unexpected_percent is not None:
            parts.append(f"unexpected={self.unexpected_percent:.3g}%")
        bounds = {k: self.kwargs[k] for k in ("min_value", "max_value", "mostly") if k in self.kwargs}
        if bounds:
            parts.append("expected " + ", ".join(f"{k}={v}" for k, v in bounds.items()))
        if isinstance(self.kwargs.get("quantile_ranges"), dict):
            q = self.kwargs["quantile_ranges"]
            parts.append("expected " + ", ".join(f"q{p}∈{r}" for p, r in zip(q.get("quantiles", []),
                                                                              q.get("value_ranges", []), strict=False)))
        if self.sample_unexpected:
            parts.append("e.g. " + ", ".join(_fmt(v) for v in self.sample_unexpected[:3]))
        return "; ".join(parts)


@dataclass
class TableResult:
    table: str
    layer: str
    rows_validated: int
    scope: str
    outcomes: list[ExpectationOutcome]
    error: str | None = None

    @property
    def success(self) -> bool:
        return self.error is None and all(o.success for o in self.outcomes)

    @property
    def critical_failures(self) -> list[ExpectationOutcome]:
        return [o for o in self.outcomes if not o.success and o.severity == "critical"]

    @property
    def failures(self) -> list[ExpectationOutcome]:
        return [o for o in self.outcomes if not o.success]

    @property
    def success_percent(self) -> float:
        if not self.outcomes:
            return 0.0 if self.error else 100.0
        return 100.0 * sum(o.success for o in self.outcomes) / len(self.outcomes)

    @property
    def status(self) -> str:
        if self.error:
            return "ERROR"
        if self.critical_failures:
            return "FAILED"
        return "WARN" if self.failures else "PASSED"


@dataclass
class DQReport:
    run_id: str
    environment: str
    engine: str
    started_at: str
    finished_at: str = ""
    tables: list[TableResult] = field(default_factory=list)

    # ---- aggregates ---------------------------------------------------------------------
    @property
    def total(self) -> int:
        return sum(len(t.outcomes) for t in self.tables)

    @property
    def passed(self) -> int:
        return sum(o.success for t in self.tables for o in t.outcomes)

    @property
    def success(self) -> bool:
        return all(t.success for t in self.tables)

    @property
    def has_critical_failures(self) -> bool:
        return any(t.critical_failures or t.error for t in self.tables)

    @property
    def status(self) -> str:
        if self.has_critical_failures:
            return "FAILED"
        return "PASSED" if self.success else "PASSED WITH WARNINGS"

    # ---- serialisation ----------------------------------------------------------------
    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["summary"] = {"status": self.status, "expectations": self.total, "passed": self.passed,
                        "failed": self.total - self.passed, "tables": len(self.tables)}
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), default=_json_default, indent=2)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> DQReport:
        tables = [TableResult(**{**t, "outcomes": [ExpectationOutcome(**o) for o in t["outcomes"]]})
                  for t in d.get("tables", [])]
        return cls(run_id=d["run_id"], environment=d["environment"], engine=d["engine"],
                   started_at=d["started_at"], finished_at=d.get("finished_at", ""), tables=tables)

    def to_records(self) -> list[dict[str, Any]]:
        """Flat rows for the ``ops_dq_results`` Delta table."""
        out = []
        for t in self.tables:
            for o in t.outcomes or [ExpectationOutcome("table_error", None, False, "critical", {}, error=t.error)]:
                out.append({
                    "run_id": self.run_id, "environment": self.environment, "engine": self.engine,
                    "validated_at": self.finished_at or self.started_at, "layer": t.layer, "table_name": t.table,
                    "rows_validated": t.rows_validated, "expectation": o.expectation, "column_name": o.column,
                    "severity": o.severity, "success": bool(o.success),
                    "observed_value": None if o.observed_value is None else json.dumps(o.observed_value, default=_json_default)[:1000],
                    "unexpected_percent": o.unexpected_percent, "details": o.detail()[:2000],
                })
        return out

    # ---- renderers ----------------------------------------------------------------------
    def to_telegram_html(self, max_failures_per_table: int = 6) -> str:
        """Compact summary for a Telegram message (HTML parse mode, < 4096 chars)."""
        icon = {"PASSED": "✅", "WARN": "⚠️", "FAILED": "❌", "ERROR": "🛑"}
        head = {"FAILED": "❌", "PASSED": "✅"}.get(self.status, "⚠️")
        lines = [
            f"{head} <b>Data quality report</b> — {html.escape(self.status)}",
            f"<i>env</i> {html.escape(self.environment)} · <i>engine</i> {self.engine} · "
            f"<i>run</i> <code>{self.run_id}</code>",
            f"<b>{self.passed}/{self.total}</b> expectations passed across {len(self.tables)} tables",
            "",
        ]
        for t in self.tables:
            lines.append(f"{icon[t.status]} <b>{html.escape(t.layer)}.{html.escape(t.table)}</b> — "
                         f"{t.success_percent:.0f}% ({t.rows_validated:,} rows, {html.escape(t.scope)})")
            if t.error:
                lines.append(f"   🛑 <code>{html.escape(t.error[:300])}</code>")
            for o in t.failures[:max_failures_per_table]:
                sev = "🔴" if o.severity == "critical" else "🟡"
                lines.append(f"   {sev} <code>{html.escape(o.label)}</code>")
                if o.detail():
                    lines.append(f"      {html.escape(o.detail()[:200])}")
            if len(t.failures) > max_failures_per_table:
                lines.append(f"   … {len(t.failures) - max_failures_per_table} more")
        msg = "\n".join(lines)
        if len(msg) > 4000:
            msg = msg[:3950] + "\n… (truncated, see attached HTML report)"
        return msg

    def to_html(self) -> str:
        """Self-contained HTML report (attached to the Telegram message / stored in OneLake)."""
        badge = {"PASSED": "#1a7f37", "WARN": "#9a6700", "FAILED": "#cf222e", "ERROR": "#cf222e"}
        rows = []
        for t in self.tables:
            rows.append(
                f"<h2><span class='b' style='background:{badge[t.status]}'>{t.status}</span> "
                f"{html.escape(t.layer)}.{html.escape(t.table)}</h2>"
                f"<p class='m'>{t.rows_validated:,} rows validated · scope: {html.escape(t.scope)} · "
                f"{t.success_percent:.1f}% expectations passed</p>")
            if t.error:
                rows.append(f"<pre class='err'>{html.escape(t.error)}</pre>")
            rows.append("<table><tr><th></th><th>Expectation</th><th>Severity</th><th>Result</th></tr>")
            for o in sorted(t.outcomes, key=lambda o: (o.success, o.severity != "critical")):
                rows.append(
                    f"<tr class='{'ok' if o.success else 'ko'}'><td>{'✔' if o.success else '✘'}</td>"
                    f"<td><code>{html.escape(o.label)}</code></td><td>{o.severity}</td>"
                    f"<td>{html.escape(o.detail())}</td></tr>")
            rows.append("</table>")
        return f"""<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Data quality report {self.run_id}</title>
<style>
:root{{--bg:#fff;--fg:#1f2328;--mut:#59636e;--line:#d1d9e0;--ko:#ffebe9;}}
@media (prefers-color-scheme:dark){{:root{{--bg:#0d1117;--fg:#e6edf3;--mut:#9198a1;--line:#3d444d;--ko:#3c1618;}}}}
body{{font:14px/1.45 system-ui,sans-serif;background:var(--bg);color:var(--fg);margin:0 auto;max-width:1100px;padding:16px}}
h1{{font-size:22px}} h2{{font-size:17px;margin-top:28px}} .m{{color:var(--mut);margin:4px 0 8px}}
.b{{color:#fff;border-radius:4px;padding:1px 7px;font-size:12px;vertical-align:middle}}
table{{border-collapse:collapse;width:100%}} td,th{{border-bottom:1px solid var(--line);padding:5px 8px;text-align:left;vertical-align:top}}
tr.ko{{background:var(--ko)}} code{{font-size:12.5px;word-break:break-all}} .err{{white-space:pre-wrap;background:var(--ko);padding:8px}}
</style></head><body>
<h1>Data quality report — {html.escape(self.status)}</h1>
<p class="m">Environment <b>{html.escape(self.environment)}</b> · engine {self.engine} · run <code>{self.run_id}</code>
 · {html.escape(self.started_at)} → {html.escape(self.finished_at)}<br>
<b>{self.passed}/{self.total}</b> expectations passed across {len(self.tables)} tables (Great Expectations)</p>
{''.join(rows)}
</body></html>"""


def _fmt(v: Any) -> str:
    if isinstance(v, float):
        return f"{v:.4g}"
    if isinstance(v, dict) and "values" in v:
        return "[" + ", ".join(_fmt(x) for x in v["values"]) + "]"
    if isinstance(v, (list, tuple)):
        return "[" + ", ".join(_fmt(x) for x in v) + "]"
    return str(v)[:80]


def _json_default(o: Any) -> Any:
    if isinstance(o, (dt.date, dt.datetime)):
        return o.isoformat()
    for attr in ("item", "tolist"):  # numpy scalars / arrays
        if hasattr(o, attr):
            try:
                return getattr(o, attr)()
            except Exception:
                pass
    return str(o)


def now_iso() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
