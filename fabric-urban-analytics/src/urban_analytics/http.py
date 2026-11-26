"""HTTP clients used by connectors.

``LiveHttpClient``   - requests + retries/backoff + optional throttling (API rate limits).
``FixtureHttpClient`` - serves recorded/synthetic responses from disk (local dev, CI, tests).
Both expose the same tiny interface so connectors never know which one they use.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

log = logging.getLogger(__name__)


@dataclass
class HttpResponse:
    status: int
    content: bytes
    url: str
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    def json(self) -> Any:
        return json.loads(self.content.decode("utf-8"))

    def text(self) -> str:
        return self.content.decode("utf-8")

    def raise_for_status(self) -> None:
        if not self.ok:
            raise HttpError(self.status, self.url, self.content[:500].decode("utf-8", "replace"))


class HttpError(RuntimeError):
    def __init__(self, status: int, url: str, body: str = ""):
        super().__init__(f"HTTP {status} for {url}: {body}")
        self.status = status
        self.url = url


class HttpClient(Protocol):
    def get(self, url: str, params: dict[str, Any] | None = None,
            headers: dict[str, str] | None = None) -> HttpResponse: ...


class LiveHttpClient:
    def __init__(self, timeout: float = 60, retries: int = 5, backoff: float = 1.5,
                 min_interval_seconds: float = 0.0, user_agent: str = "urban-analytics/1.0"):
        import requests
        from requests.adapters import HTTPAdapter
        from urllib3.util.retry import Retry

        self.timeout = timeout
        self.min_interval = min_interval_seconds
        self._last_call = 0.0
        self._lock = threading.Lock()
        retry = Retry(total=retries, backoff_factor=backoff, status_forcelist=(429, 500, 502, 503, 504),
                      allowed_methods=("GET",), respect_retry_after_header=True)
        self.session = requests.Session()
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        self.session.mount("http://", HTTPAdapter(max_retries=retry))
        self.session.headers["User-Agent"] = user_agent

    def _throttle(self) -> None:
        if self.min_interval <= 0:
            return
        with self._lock:
            wait = self.min_interval - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()

    def get(self, url, params=None, headers=None) -> HttpResponse:
        self._throttle()
        r = self.session.get(url, params=params, headers=headers, timeout=self.timeout)
        return HttpResponse(r.status_code, r.content, r.url, dict(r.headers))


def _norm_params(params: dict[str, Any] | None) -> dict[str, str]:
    return {str(k): str(v) for k, v in (params or {}).items()}


class FixtureHttpClient:
    """Replays responses described by ``<fixtures_dir>/index.json``.

    index.json = [{"url": "...", "params": {...}, "file": "relative/path", "status": 200}, ...]
    (``url_prefix`` may replace ``url`` for endpoints whose URL embeds the query window.)
    A request matches an entry when the URL is equal and every param in the entry equals the
    request param (entries may omit params that should be ignored). Unmatched requests -> 404,
    which mirrors e.g. "TLC file not published yet".
    """

    def __init__(self, fixtures_dir: str | Path):
        self.dir = Path(fixtures_dir)
        index_file = self.dir / "index.json"
        if not index_file.exists():
            raise FileNotFoundError(
                f"{index_file} not found - run `python scripts/generate_fixtures.py` first")
        self.index = json.loads(index_file.read_text())
        self.calls: list[tuple[str, dict[str, str]]] = []

    def get(self, url, params=None, headers=None) -> HttpResponse:
        p = _norm_params(params)
        self.calls.append((url, p))
        for entry in self.index:
            if "url_prefix" in entry:
                if not url.startswith(entry["url_prefix"]):
                    continue
            elif entry["url"] != url:
                continue
            ep = _norm_params(entry.get("params"))
            if all(p.get(k) == v for k, v in ep.items()):
                content = (self.dir / entry["file"]).read_bytes()
                return HttpResponse(entry.get("status", 200), content, url)
        log.debug("fixture miss %s %s", url, p)
        return HttpResponse(404, b'{"detail":"not found"}', url)


def build_http_client(http_cfg: dict[str, Any], base_dir: Path | None = None) -> HttpClient:
    mode = http_cfg.get("mode", "live")
    if mode == "fixtures":
        d = Path(http_cfg.get("fixtures_dir", "tests/fixtures/http"))
        if not d.is_absolute() and base_dir is not None:
            d = base_dir / d
        return FixtureHttpClient(d)
    return LiveHttpClient(timeout=http_cfg.get("timeout", 60), retries=http_cfg.get("retries", 5),
                          backoff=http_cfg.get("backoff", 1.5))
