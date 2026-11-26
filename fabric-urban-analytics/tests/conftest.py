from __future__ import annotations

import json
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]


def write_test_env(conf_dir: Path, lake_root: Path, fixtures_dir: Path, extra: str = "") -> None:
    (conf_dir / "environments").mkdir(parents=True, exist_ok=True)
    (conf_dir / "environments" / "test.yml").write_text(textwrap.dedent(f"""\
        name: test
        storage: {{kind: local, root: "{lake_root}"}}
        lakehouses: {{bronze: LH_Bronze, silver: LH_Silver, gold: LH_Gold}}
        http: {{mode: fixtures, fixtures_dir: "{fixtures_dir}"}}
        defaults: {{start_date: "2025-01-01", end_date: "2025-03-31"}}
        vars: {{date_dim_start: "2024-06-01", date_dim_end: "2025-12-31", home_country_iso3: USA}}
        spark: {{spark.sql.session.timeZone: UTC, spark.sql.ansi.enabled: "false"}}
        secrets: {{openaq_api_key: {{default: test-key}}}}
        source_overrides:
          openaq_air_quality: {{ingestion: {{engine: notebook}}}}
          worldbank_gdp: {{ingestion: {{engine: notebook}}}}
          ecb_fx: {{ingestion: {{engine: notebook}}}}
          nyc_taxi_yellow: {{ingestion: {{engine: notebook}}}}
        """) + extra)


@pytest.fixture(scope="session")
def fixtures_dir(tmp_path_factory) -> Path:
    """Small, deterministic API fixtures (generated once per test session)."""
    out = tmp_path_factory.mktemp("http_fixtures")
    subprocess.run([sys.executable, str(ROOT / "scripts" / "generate_fixtures.py"), "--out", str(out),
                    "--trips-per-month", "4000", "--seed", "7"], check=True, capture_output=True)
    return out


@pytest.fixture
def fake_ctx(tmp_path):
    """Spark-free context for connector tests."""
    from urban_analytics.config import load_config
    from urban_analytics.context import Secrets
    from urban_analytics.lake import Lake

    cfg = load_config("local")

    def make(http, params=None, secrets=None):
        return SimpleNamespace(cfg=cfg, http=http, lake=Lake({"kind": "local", "root": str(tmp_path)}, cfg.env.lakehouses),
                               secrets=Secrets(secrets or {}), run_id="testrun", params=params or {},
                               run_date=__import__("datetime").date(2025, 6, 1))
    return make


class FakeHttp:
    """Maps (url, frozenset(params)) -> payload; records calls."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def get(self, url, params=None, headers=None):
        from urban_analytics.http import HttpResponse

        self.calls.append((url, dict(params or {}), dict(headers or {})))
        for (u, match), payload in self.routes.items():
            if u == url and all(str((params or {}).get(k)) == str(v) for k, v in match):
                body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
                return HttpResponse(200, body, url)
        return HttpResponse(404, b"{}", url)


@pytest.fixture
def fake_http():
    return FakeHttp
