"""Configuration loading and validation.

All behaviour of the platform is driven by YAML metadata:

* ``conf/environments/<env>.yml``  - where data lives (local disk vs OneLake), HTTP mode, secrets.
* ``conf/sources/*.yml``           - one file per data source (ingestion + bronze + silver + quality).
* ``conf/gold/models.yml``         - gold models (Spark SQL files) and their dependencies.

Adding a new dataset therefore means *adding a YAML file* (and, only if needed, a small transform
hook or connector plugin). See ``docs/extending.md``.

Extra configuration directories can be layered on top of the packaged one with the
``UA_EXTRA_CONF_DIRS`` environment variable (``os.pathsep`` separated) or the ``extra_conf_dirs``
argument. This allows new sources to be onboarded in a Fabric workspace (e.g. from
``Files/conf`` of a lakehouse) without rebuilding the wheel.
"""

from __future__ import annotations

import importlib
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

PACKAGE_CONF_DIR = Path(__file__).parent / "conf"

VALID_ENGINES = {"notebook", "pipeline", "dataflow"}
VALID_WRITE_MODES = {"overwrite", "append", "merge", "replace_partition"}
VALID_TYPES = {
    "string", "int", "bigint", "smallint", "double", "float", "boolean", "date", "timestamp",
    "decimal(18,2)", "decimal(18,4)", "decimal(18,6)", "long",
}
VALID_SEVERITIES = {"critical", "warning", "info"}


class ConfigError(ValueError):
    """Raised when configuration metadata is invalid."""


# --------------------------------------------------------------------------------------
# Data classes
# --------------------------------------------------------------------------------------
@dataclass(frozen=True)
class SourceConfig:
    name: str
    description: str
    domain: str
    owner: str
    enabled: bool
    schedule: str
    ingestion: dict[str, Any]
    bronze: dict[str, Any]
    silver: dict[str, Any]
    quality: dict[str, Any]
    lineage: dict[str, Any]
    file: str = ""

    @property
    def engine(self) -> str:
        return self.ingestion.get("engine", "notebook")

    @property
    def connector(self) -> str:
        return self.ingestion.get("connector", "")

    @property
    def options(self) -> dict[str, Any]:
        return self.ingestion.get("options", {}) or {}

    @property
    def bronze_table(self) -> str:
        return self.bronze["table"]

    @property
    def silver_table(self) -> str:
        return self.silver["table"]

    @property
    def tags(self) -> list[str]:
        return list(self.ingestion.get("tags", []))


@dataclass(frozen=True)
class GoldModel:
    name: str
    sql: str
    depends_on: list[str]
    description: str = ""
    write_mode: str = "overwrite"
    partition_by: list[str] = field(default_factory=list)
    columns: dict[str, str] = field(default_factory=dict)
    warehouse_table: str | None = None


@dataclass(frozen=True)
class EnvConfig:
    name: str
    storage: dict[str, Any]
    lakehouses: dict[str, str]
    http: dict[str, Any]
    defaults: dict[str, Any]
    secrets: dict[str, Any]
    vars: dict[str, Any]
    spark: dict[str, Any]
    source_overrides: dict[str, Any] = field(default_factory=dict)

    @property
    def storage_kind(self) -> str:
        return self.storage.get("kind", "local")


@dataclass(frozen=True)
class ProjectConfig:
    env: EnvConfig
    sources: dict[str, SourceConfig]
    gold_models: list[GoldModel]
    conf_dirs: list[Path]
    quality: dict[str, Any] = field(default_factory=dict)

    # ---- helpers -------------------------------------------------------------------
    def enabled_sources(self) -> list[SourceConfig]:
        return [s for s in self.sources.values() if s.enabled]

    def select_sources(self, selector: str | list[str] | None = "all") -> list[SourceConfig]:
        """Select sources by name, domain, tag (``tag:hourly``) or ``all``."""
        if selector in (None, "", "all", ["all"]):
            return self.enabled_sources()
        items = selector if isinstance(selector, list) else [s.strip() for s in str(selector).split(",")]
        out: list[SourceConfig] = []
        for item in items:
            if not item:
                continue
            if item.startswith("tag:"):
                matches = [s for s in self.enabled_sources() if item[4:] in s.tags]
            elif item.startswith("domain:"):
                matches = [s for s in self.enabled_sources() if s.domain == item[7:]]
            elif item in self.sources:
                matches = [self.sources[item]]
            else:
                raise ConfigError(f"Unknown source selector '{item}'. Known: {sorted(self.sources)}")
            out.extend(m for m in matches if m not in out)
        return out

    def source_by_silver_table(self, table: str) -> SourceConfig | None:
        return next((s for s in self.sources.values() if s.silver.get("table") == table), None)

    def gold_model(self, name: str) -> GoldModel:
        for m in self.gold_models:
            if m.name == name:
                return m
        raise ConfigError(f"Unknown gold model '{name}'")

    def gold_sql_path(self, model: GoldModel) -> Path:
        for d in reversed(self.conf_dirs):
            p = d / "gold" / "sql" / model.sql
            if p.exists():
                return p
        raise ConfigError(f"SQL file '{model.sql}' for gold model '{model.name}' not found")

    def seed_path(self, name: str) -> Path:
        for d in reversed(self.conf_dirs):
            p = d / "seeds" / name
            if p.exists():
                return p
        raise ConfigError(f"Seed file '{name}' not found in {self.conf_dirs}")


# --------------------------------------------------------------------------------------
# Loading
# --------------------------------------------------------------------------------------
def _read_yaml(path: Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, dict):
        raise ConfigError(f"{path}: top level must be a mapping")
    return data


def _deep_merge(base: dict, override: dict) -> dict:
    out = dict(base)
    for k, v in override.items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def _conf_dirs(extra: list[str | Path] | None) -> list[Path]:
    dirs = [PACKAGE_CONF_DIR]
    env_extra = os.environ.get("UA_EXTRA_CONF_DIRS", "")
    for d in [*(p for p in env_extra.split(os.pathsep) if p), *(extra or [])]:
        p = Path(d)
        if p.exists():
            dirs.append(p)
    return dirs


def load_env(env: str, conf_dirs: list[Path]) -> EnvConfig:
    raw: dict[str, Any] = {}
    found = False
    for d in conf_dirs:
        p = d / "environments" / f"{env}.yml"
        if p.exists():
            raw = _deep_merge(raw, _read_yaml(p))
            found = True
    if not found:
        raise ConfigError(f"Environment '{env}' not found in {conf_dirs}")
    return EnvConfig(
        name=raw.get("name", env),
        storage=raw.get("storage", {"kind": "local", "root": ".lake"}),
        lakehouses=raw.get("lakehouses", {"bronze": "LH_Bronze", "silver": "LH_Silver", "gold": "LH_Gold"}),
        http=raw.get("http", {"mode": "live"}),
        defaults=raw.get("defaults", {}),
        secrets=raw.get("secrets", {}),
        vars=raw.get("vars", {}),
        spark=raw.get("spark", {}),
        source_overrides=raw.get("source_overrides", {}) or {},
    )


def load_sources(conf_dirs: list[Path], overrides: dict[str, Any] | None = None) -> dict[str, SourceConfig]:
    """Load ``sources/*.yml`` from every conf dir; env ``source_overrides`` are applied last."""
    sources: dict[str, SourceConfig] = {}
    for d in conf_dirs:
        for p in sorted((d / "sources").glob("*.y*ml")):
            raw = _read_yaml(p)
            name = raw.get("name") or p.stem
            # later conf dirs override earlier ones (layering)
            if name in sources:
                raw = _deep_merge(_source_to_dict(sources[name]), raw)
            if overrides and name in overrides:
                raw = _deep_merge(raw, overrides[name])
            sources[name] = SourceConfig(
                name=name,
                description=raw.get("description", ""),
                domain=raw.get("domain", "general"),
                owner=raw.get("owner", "data-engineering"),
                enabled=bool(raw.get("enabled", True)),
                schedule=raw.get("schedule", "daily"),
                ingestion=raw.get("ingestion", {}),
                bronze=raw.get("bronze", {}),
                silver=raw.get("silver", {}),
                quality=raw.get("quality", {}),
                lineage=raw.get("lineage", {}),
                file=str(p),
            )
    return sources


def _source_to_dict(s: SourceConfig) -> dict[str, Any]:
    return {
        "name": s.name, "description": s.description, "domain": s.domain, "owner": s.owner,
        "enabled": s.enabled, "schedule": s.schedule, "ingestion": s.ingestion, "bronze": s.bronze,
        "silver": s.silver, "quality": s.quality, "lineage": s.lineage,
    }


def load_gold_models(conf_dirs: list[Path]) -> list[GoldModel]:
    models: dict[str, GoldModel] = {}
    for d in conf_dirs:
        p = d / "gold" / "models.yml"
        if not p.exists():
            continue
        for m in _read_yaml(p).get("models", []):
            models[m["name"]] = GoldModel(
                name=m["name"],
                sql=m.get("sql", f"{m['name']}.sql"),
                depends_on=list(m.get("depends_on", [])),
                description=m.get("description", ""),
                write_mode=m.get("write_mode", "overwrite"),
                partition_by=list(m.get("partition_by", [])),
                columns=dict(m.get("columns", {})),
                warehouse_table=m.get("warehouse_table"),
            )
    return list(models.values())


def load_quality_settings(conf_dirs: list[Path]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for d in conf_dirs:
        p = d / "quality" / "settings.yml"
        if p.exists():
            out = _deep_merge(out, _read_yaml(p))
    return out


def load_config(env: str | None = None, extra_conf_dirs: list[str | Path] | None = None,
                validate: bool = True) -> ProjectConfig:
    env = env or os.environ.get("UA_ENV", "local")
    dirs = _conf_dirs(extra_conf_dirs)
    env_cfg = load_env(env, dirs)
    cfg = ProjectConfig(
        env=env_cfg,
        sources=load_sources(dirs, env_cfg.source_overrides),
        gold_models=load_gold_models(dirs),
        conf_dirs=dirs,
        quality=load_quality_settings(dirs),
    )
    if validate:
        errors = validate_config(cfg)
        if errors:
            raise ConfigError("Invalid configuration:\n  - " + "\n  - ".join(errors))
    return cfg


# --------------------------------------------------------------------------------------
# Validation
# --------------------------------------------------------------------------------------
def _check_hook(path: str) -> str | None:
    if ":" not in path:
        return f"hook '{path}' must look like 'package.module:function'"
    mod, attr = path.split(":", 1)
    try:
        module = importlib.import_module(mod)
    except Exception as exc:  # pragma: no cover - message only
        return f"cannot import '{mod}': {exc}"
    if not hasattr(module, attr):
        return f"'{mod}' has no attribute '{attr}'"
    return None


def validate_config(cfg: ProjectConfig) -> list[str]:
    """Return a list of human readable configuration errors (empty == valid)."""
    from .connectors import is_known_connector  # local import to avoid cycles

    errors: list[str] = []
    bronze_tables: dict[str, str] = {}
    silver_tables: dict[str, str] = {}

    for s in cfg.sources.values():
        where = f"source '{s.name}' ({Path(s.file).name})"
        if s.engine not in VALID_ENGINES:
            errors.append(f"{where}: ingestion.engine '{s.engine}' not in {sorted(VALID_ENGINES)}")
        if not s.connector:
            errors.append(f"{where}: ingestion.connector is required")
        elif not is_known_connector(s.connector):
            errors.append(f"{where}: unknown connector '{s.connector}'")
        if not s.bronze.get("table"):
            errors.append(f"{where}: bronze.table is required")
        if not s.silver.get("table"):
            errors.append(f"{where}: silver.table is required")
        for layer, spec in (("bronze", s.bronze), ("silver", s.silver)):
            mode = spec.get("write_mode", "append" if layer == "bronze" else "merge")
            if mode not in VALID_WRITE_MODES:
                errors.append(f"{where}: {layer}.write_mode '{mode}' invalid")
            if mode == "merge" and layer == "silver" and not (spec.get("merge_keys") or spec.get("dedup", {}).get("keys")):
                errors.append(f"{where}: silver merge requires merge_keys or dedup.keys")
            if mode == "replace_partition" and not spec.get("partition_columns"):
                errors.append(f"{where}: {layer}.replace_partition requires partition_columns")
        for col, typ in (s.bronze.get("schema") or {}).items():
            if typ not in VALID_TYPES:
                errors.append(f"{where}: bronze.schema.{col} has unsupported type '{typ}'")
        for col, spec in (s.silver.get("columns") or {}).items():
            if not isinstance(spec, dict) or "type" not in spec:
                errors.append(f"{where}: silver.columns.{col} needs a 'type'")
            elif spec["type"] not in VALID_TYPES:
                errors.append(f"{where}: silver.columns.{col} has unsupported type '{spec['type']}'")
        for hook_key in ("pre_transform", "post_transform"):
            hook = s.silver.get(hook_key)
            if hook and (err := _check_hook(hook)):
                errors.append(f"{where}: silver.{hook_key}: {err}")
        for tbl, kind, registry in ((s.bronze.get("table"), "bronze", bronze_tables),
                                     (s.silver.get("table"), "silver", silver_tables)):
            if tbl and tbl in registry:
                errors.append(f"{where}: {kind} table '{tbl}' already used by source '{registry[tbl]}'")
            elif tbl:
                registry[tbl] = s.name
        for layer, expectations in (s.quality or {}).items():
            if layer not in ("bronze", "silver"):
                errors.append(f"{where}: quality layer '{layer}' must be bronze or silver")
                continue
            errors.extend(f"{where}: quality.{layer}: {e}" for e in _validate_expectations(expectations))

    # gold models: dependencies must resolve and be acyclic
    model_names = {m.name for m in cfg.gold_models}
    for m in cfg.gold_models:
        for dep in m.depends_on:
            layer, _, table = dep.partition(".")
            if layer == "silver" and table not in silver_tables or layer == "gold" and table not in model_names:
                errors.append(f"gold model '{m.name}': unknown dependency '{dep}'")
            elif layer == "seed":
                try:
                    cfg.seed_path(table)
                except ConfigError as exc:
                    errors.append(f"gold model '{m.name}': {exc}")
            elif layer not in ("silver", "gold", "seed"):
                errors.append(f"gold model '{m.name}': dependency '{dep}' must be silver.*, gold.* or seed.*")
        try:
            cfg.gold_sql_path(m)
        except ConfigError as exc:
            errors.append(str(exc))
    try:
        from .gold import topological_order

        topological_order(cfg.gold_models)
    except ConfigError as exc:
        errors.append(str(exc))
    for name, exps in (cfg.quality.get("gold") or {}).items():
        if name not in model_names:
            errors.append(f"quality settings: gold model '{name}' unknown")
        errors.extend(f"quality.gold.{name}: {e}" for e in _validate_expectations(exps))
    return errors


def _validate_expectations(expectations: Any) -> list[str]:
    errors = []
    if not isinstance(expectations, list):
        return ["must be a list of {expectation_name: {kwargs}}"]
    for i, exp in enumerate(expectations):
        if not isinstance(exp, dict) or len(exp) != 1:
            errors.append(f"item {i} must be a single-key mapping")
            continue
        name, kwargs = next(iter(exp.items()))
        if not name.startswith("expect_"):
            errors.append(f"item {i}: '{name}' is not a Great Expectations expectation name")
        sev = (kwargs or {}).get("severity", "warning")
        if sev not in VALID_SEVERITIES:
            errors.append(f"item {i}: severity '{sev}' invalid")
    return errors
