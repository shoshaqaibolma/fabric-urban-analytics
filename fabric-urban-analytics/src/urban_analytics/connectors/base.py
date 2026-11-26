"""Connector plugin contract.

A connector *acquires* raw data for one source and lands it, unchanged in content, under
``LH_Bronze/Files/landing/<source>/<batch>/``. Loading landed files into Bronze Delta tables is
done generically by :mod:`urban_analytics.bronze`, so a connector only needs to know how to talk
to the outside world.

Register a new connector with::

    from urban_analytics.connectors import register_connector, Connector

    @register_connector("my_api")
    class MyApiConnector(Connector):
        def fetch(self, window): ...

or reference any importable class from YAML: ``connector: "my_pkg.my_module:MyApiConnector"``.
"""

from __future__ import annotations

import datetime as dt
import itertools
import json
import logging
import re
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any

from ..config import SourceConfig

log = logging.getLogger(__name__)

_SECRET_RE = re.compile(r"\{secret:([A-Za-z0-9_]+)\}")


@dataclass(frozen=True)
class IngestWindow:
    start: dt.date
    end: dt.date

    def chunks(self, days: int | None) -> list[IngestWindow]:
        if not days:
            return [self]
        out, cur = [], self.start
        while cur <= self.end:
            nxt = min(cur + dt.timedelta(days=days - 1), self.end)
            out.append(IngestWindow(cur, nxt))
            cur = nxt + dt.timedelta(days=1)
        return out

    def months(self) -> list[tuple[int, int]]:
        out, y, m = [], self.start.year, self.start.month
        while (y, m) <= (self.end.year, self.end.month):
            out.append((y, m))
            y, m = (y + 1, 1) if m == 12 else (y, m + 1)
        return out


@dataclass
class LandedBatch:
    """Files landed for one logical batch (e.g. one month, one API pull)."""

    source: str
    batch_id: str
    files: list[str]
    fmt: str  # parquet | json | csv
    period: str | None = None
    record_count: int | None = None
    watermark: str | None = None
    meta: dict[str, Any] = field(default_factory=dict)


class Connector(ABC):
    def __init__(self, source: SourceConfig, ctx):
        self.source = source
        self.ctx = ctx
        self.options = source.options
        rpm = self.options.get("rate_limit_per_minute")
        if ctx.cfg.env.http.get("mode") == "fixtures":  # no API quota to respect when replaying fixtures
            rpm = None
        self._min_interval = 60.0 / rpm if rpm else 0.0
        self._last_call = 0.0

    # -- helpers available to all connectors ---------------------------------------------
    @property
    def landing_root(self) -> str:
        return self.ctx.lake.file_path("bronze", f"landing/{self.source.name}")

    def landing_path(self, batch: str, filename: str) -> str:
        return f"{self.landing_root}/{batch}/{filename}"

    def render(self, value: Any, variables: dict[str, Any]) -> Any:
        """Render ``{var}`` templates (str.format syntax) and ``{secret:name}`` references."""
        if isinstance(value, str):
            def _secret(m: re.Match) -> str:
                secret = self.ctx.secrets.get(m.group(1))
                if secret is None:
                    raise RuntimeError(f"Secret '{m.group(1)}' required by source '{self.source.name}' is not set")
                return secret

            value = _SECRET_RE.sub(_secret, value)
            try:
                return value.format(**variables)
            except (KeyError, IndexError, ValueError):
                return value
        if isinstance(value, dict):
            return {k: self.render(v, variables) for k, v in value.items()}
        if isinstance(value, list):
            return [self.render(v, variables) for v in value]
        return value

    def http_get(self, url: str, params: dict | None = None, headers: dict | None = None):
        if self._min_interval:
            wait = self._min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
        return self.ctx.http.get(url, params=params, headers=headers)

    def iterate_combinations(self) -> list[dict[str, Any]]:
        """Cartesian product of ``options.iterate`` lists -> list of variable dicts."""
        iterate = self.options.get("iterate") or {}
        if not iterate:
            return [{}]
        keys = list(iterate)
        return [dict(zip(keys, combo, strict=False)) for combo in itertools.product(*(iterate[k] for k in keys))]

    def write_jsonl(self, batch: str, records: list[dict[str, Any]], part: int = 0) -> str:
        path = self.landing_path(batch, f"part-{part:05d}.jsonl")
        payload = "\n".join(json.dumps(r, default=str, ensure_ascii=False) for r in records)
        self.ctx.lake.write_text(path, payload + ("\n" if payload else ""))
        return path

    def batch_id(self, suffix: str = "") -> str:
        stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%S")
        return f"{stamp}_{self.ctx.run_id}{('_' + suffix) if suffix else ''}"

    # -- contract -----------------------------------------------------------------------
    @abstractmethod
    def fetch(self, window: IngestWindow) -> list[LandedBatch]:
        """Acquire data for ``window`` and land it. Return landed batches (may be empty)."""

    def discover(self, already_loaded: set[str]) -> list[LandedBatch]:
        """Find files landed by an *external* engine (Fabric pipeline) that bronze has not loaded yet.

        Default implementation: every sub-folder of the landing root is one period/batch.
        """
        fmt = self.options.get("format", "parquet")
        out = []
        for folder in self.ctx.lake.list_dir(self.landing_root):
            period = folder.rstrip("/").rsplit("/", 1)[-1]
            if period in already_loaded or period.startswith("_"):
                continue
            files = [f for f in self.ctx.lake.list_dir(folder) if f.endswith(f".{fmt}")]
            if files:
                out.append(LandedBatch(self.source.name, f"{period}_{self.ctx.run_id}", files, fmt, period=period))
        return out


def get_path(obj: Any, path: str | None) -> Any:
    """Tiny JSON-path: ``"1"`` -> obj[1]; ``"meta.found"`` -> obj['meta']['found']; ``""`` -> obj."""
    if path in (None, "", "$"):
        return obj
    cur = obj
    for part in str(path).split("."):
        if cur is None:
            return None
        if isinstance(cur, list):
            cur = cur[int(part)] if part.lstrip("-").isdigit() and int(part) < len(cur) else None
        elif isinstance(cur, dict):
            cur = cur.get(part)
        else:
            return None
    return cur


def flatten(record: dict[str, Any], sep: str = "_", prefix: str = "") -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in record.items():
        key = f"{prefix}{sep}{k}" if prefix else str(k)
        if isinstance(v, dict):
            out.update(flatten(v, sep, key))
        elif isinstance(v, list):
            out[key] = json.dumps(v, default=str)
        else:
            out[key] = v
    return out
