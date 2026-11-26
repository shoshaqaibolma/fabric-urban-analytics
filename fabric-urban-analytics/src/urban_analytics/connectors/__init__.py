"""Connector registry (plugin system).

Built-in connectors register themselves with :func:`register_connector`. A source YAML can also
reference any importable class with ``connector: "package.module:ClassName"``.
"""

from __future__ import annotations

import importlib

from .base import Connector, IngestWindow, LandedBatch, flatten, get_path

_REGISTRY: dict[str, type[Connector]] = {}


def register_connector(name: str):
    def deco(cls: type[Connector]) -> type[Connector]:
        _REGISTRY[name] = cls
        return cls

    return deco


def _load_builtins() -> None:
    from . import http_file, openaq, rest_json  # noqa: F401  (registers on import)


def get_connector_class(name: str) -> type[Connector]:
    _load_builtins()
    if name in _REGISTRY:
        return _REGISTRY[name]
    if ":" in name:
        mod, attr = name.split(":", 1)
        cls = getattr(importlib.import_module(mod), attr)
        if not issubclass(cls, Connector):
            raise TypeError(f"{name} is not a Connector subclass")
        return cls
    raise KeyError(f"Unknown connector '{name}'. Registered: {sorted(_REGISTRY)}")


def is_known_connector(name: str) -> bool:
    try:
        get_connector_class(name)
        return True
    except Exception:
        return False


def registered_connectors() -> list[str]:
    _load_builtins()
    return sorted(_REGISTRY)


__all__ = [
    "Connector", "IngestWindow", "LandedBatch", "flatten", "get_path", "register_connector",
    "get_connector_class", "is_known_connector", "registered_connectors",
]
