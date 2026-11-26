"""Bot-independent logic: argument parsing, running checks, state (subscriptions, last report)."""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, field
from pathlib import Path

from ...quality import DQReport, collect_targets

log = logging.getLogger(__name__)

HELP = (
    "🧪 <b>Data quality bot</b> (Great Expectations on the Fabric lakehouse)\n\n"
    "/dq — run all suites\n"
    "/dq <code>silver</code> | <code>gold</code> — run one layer\n"
    "/dq <code>taxi_trips</code>[,<code>weather_hourly</code>] — run specific tables\n"
    "/tables — list tables with suites\n"
    "/last — show the last report again\n"
    "/subscribe — daily report + immediate alerts on critical failures\n"
    "/unsubscribe — stop daily reports\n"
    "/whoami — show this chat id (for the allow-list)"
)


@dataclass
class BotState:
    path: Path
    subscribers: set[int] = field(default_factory=set)
    last_report: dict | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    @classmethod
    def load(cls, path: str | Path) -> BotState:
        p = Path(path)
        if p.exists():
            d = json.loads(p.read_text())
            return cls(p, set(d.get("subscribers", [])), d.get("last_report"))
        return cls(p)

    def save(self) -> None:
        with self._lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps({"subscribers": sorted(self.subscribers), "last_report": self.last_report},
                                      default=str))
            tmp.replace(self.path)


class DQService:
    def __init__(self, backend, state: BotState):
        self.backend = backend
        self.state = state
        self._running = threading.Lock()

    def tables_text(self) -> str:
        lines = ["📋 <b>Tables with data quality suites</b>"]
        layer = None
        for t in collect_targets(self.backend.cfg):
            if t.layer != layer:
                layer = t.layer
                lines.append(f"\n<b>{layer}</b>")
            lines.append(f"• <code>{t.table}</code> — {len(t.expectations)} expectations")
        return "\n".join(lines)

    @staticmethod
    def parse_targets(args: list[str]) -> str | None:
        joined = ",".join(a.strip() for a in args if a.strip())
        return joined or None

    def validate_targets(self, targets: str | None) -> None:
        collect_targets(self.backend.cfg, targets)  # raises KeyError with known tables

    def run(self, targets: str | None, progress=None) -> DQReport:
        if not self._running.acquire(blocking=False):
            raise RuntimeError("A data quality run is already in progress - please wait for it to finish.")
        try:
            report = self.backend.run(targets, progress=progress)
        finally:
            self._running.release()
        self.state.last_report = report.to_dict()
        self.state.save()
        return report

    def last_report(self) -> DQReport | None:
        return DQReport.from_dict(self.state.last_report) if self.state.last_report else None
