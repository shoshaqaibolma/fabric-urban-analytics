"""Run context shared by all layers: config + Spark + storage + HTTP + secrets + run metadata."""

from __future__ import annotations

import datetime as dt
import logging
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .config import ProjectConfig, load_config
from .http import HttpClient, build_http_client
from .lake import Lake

log = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parents[2]


def get_spark(app_name: str = "urban-analytics", spark_conf: dict[str, Any] | None = None):
    """Return the active Spark session (Fabric) or build a local Delta-enabled one."""
    from pyspark.sql import SparkSession

    active = SparkSession.getActiveSession()
    if active is not None:
        for k, v in (spark_conf or {}).items():
            try:
                active.conf.set(k, str(v))
            except Exception:  # some confs are static in Fabric
                log.debug("could not set %s", k)
        return active

    from delta import configure_spark_with_delta_pip

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("UA_SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", os.environ.get("UA_SPARK_DRIVER_MEMORY", "4g"))
    )
    for k, v in (spark_conf or {}).items():
        builder = builder.config(k, str(v))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


class Secrets:
    """Resolve secrets from env vars first, then Azure Key Vault through notebookutils (Fabric)."""

    def __init__(self, spec: dict[str, Any]):
        self.spec = spec or {}
        self._cache: dict[str, str] = {}

    def get(self, name: str, default: str | None = None) -> str | None:
        if name in self._cache:
            return self._cache[name]
        spec = self.spec.get(name, {})
        if isinstance(spec, str):
            spec = {"env": spec}
        env_var = spec.get("env", name.upper())
        value = os.environ.get(env_var)
        if value is None and spec.get("keyvault"):
            kv = spec["keyvault"]
            try:  # pragma: no cover - Fabric only
                import notebookutils  # type: ignore

                value = notebookutils.credentials.getSecret(kv["vault_url"], kv["secret"])
            except Exception as exc:  # pragma: no cover
                log.warning("Key Vault lookup for '%s' failed: %s", name, exc)
        if value is None:
            value = spec.get("default", default)
        if value is not None:
            self._cache[name] = value
        return value


@dataclass
class RunContext:
    cfg: ProjectConfig
    spark: Any
    lake: Lake
    http: HttpClient
    secrets: Secrets
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex[:12])
    run_date: dt.date = field(default_factory=dt.date.today)
    base_dir: Path = REPO_ROOT
    params: dict[str, Any] = field(default_factory=dict)

    @property
    def env(self):
        return self.cfg.env

    def var(self, name: str, default: Any = None) -> Any:
        return self.params.get(name, self.cfg.env.vars.get(name, self.cfg.env.defaults.get(name, default)))


def build_context(env: str | None = None, spark=None, run_date: str | dt.date | None = None,
                  run_id: str | None = None, extra_conf_dirs: list[str] | None = None,
                  base_dir: Path | None = None, http: HttpClient | None = None,
                  **params: Any) -> RunContext:
    cfg = load_config(env, extra_conf_dirs=extra_conf_dirs)
    base = base_dir or Path(os.environ.get("UA_BASE_DIR", REPO_ROOT))
    spark_conf = {"spark.databricks.delta.schema.autoMerge.enabled": "true", **cfg.env.spark}
    spark = spark or get_spark(spark_conf=spark_conf)
    if isinstance(run_date, str) and run_date:
        run_date = dt.date.fromisoformat(run_date)
    ctx = RunContext(
        cfg=cfg,
        spark=spark,
        lake=Lake(cfg.env.storage, cfg.env.lakehouses, base_dir=base),
        http=http or build_http_client(cfg.env.http, base_dir=base),
        secrets=Secrets(cfg.env.secrets),
        run_date=run_date or dt.date.today(),
        base_dir=base,
        params={k: v for k, v in params.items() if v not in (None, "")},
    )
    if run_id:
        ctx.run_id = run_id
    log.info("context env=%s run_id=%s run_date=%s storage=%s", cfg.env.name, ctx.run_id, ctx.run_date,
             ctx.lake.kind)
    return ctx
