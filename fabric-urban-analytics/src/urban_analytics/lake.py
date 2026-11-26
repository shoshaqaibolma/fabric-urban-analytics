"""Storage abstraction: one API for local disk and Microsoft Fabric OneLake.

Layout (identical in both modes)::

    <lakehouse>/Files/landing/<source>/<period-or-batch>/<file>   raw, immutable payloads
    <lakehouse>/Tables/<table>                                     Delta tables

In Fabric the lakehouse root is ``abfss://<workspace>@onelake.dfs.fabric.microsoft.com/<LH>.Lakehouse``.
Tables written under ``Tables/`` are discovered automatically by the Lakehouse and its SQL
analytics endpoint (which the Warehouse reads through cross-database queries).
"""

from __future__ import annotations

import logging
import os
import shutil
import tempfile
import uuid
from pathlib import Path
from typing import Any

log = logging.getLogger(__name__)

ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"


def _notebookutils():  # pragma: no cover - only available inside Fabric
    try:
        import notebookutils  # type: ignore

        return notebookutils
    except ImportError:
        from notebookutils import mssparkutils  # type: ignore

        return mssparkutils


class Lake:
    """Resolves lakehouse paths and performs file + Delta IO."""

    def __init__(self, storage: dict[str, Any], lakehouses: dict[str, str], base_dir: Path | None = None):
        self.kind = storage.get("kind", "local")
        self.lakehouses = lakehouses
        if self.kind == "local":
            root = Path(storage.get("root", ".lake"))
            if not root.is_absolute():
                root = (base_dir or Path.cwd()) / root
            self.root = str(root)
        elif self.kind == "onelake":
            ws = storage.get("workspace_id") or storage["workspace"]
            self.root = f"abfss://{ws}@{ONELAKE_HOST}"
            self._ids = storage.get("lakehouse_ids", {})
        else:
            raise ValueError(f"Unsupported storage kind '{self.kind}'")

    # ---- paths ------------------------------------------------------------------------
    def lakehouse_root(self, layer: str) -> str:
        name = self.lakehouses[layer]
        if self.kind == "local":
            return f"{self.root}/{name}"
        lh_id = self._ids.get(layer)
        return f"{self.root}/{lh_id}" if lh_id else f"{self.root}/{name}.Lakehouse"

    def table_path(self, layer: str, table: str) -> str:
        return f"{self.lakehouse_root(layer)}/Tables/{table}"

    def file_path(self, layer: str, rel: str) -> str:
        return f"{self.lakehouse_root(layer)}/Files/{rel.lstrip('/')}"

    # ---- file IO ----------------------------------------------------------------------
    def write_bytes(self, path: str, data: bytes) -> str:
        if self.kind == "local":
            p = Path(path)
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_suffix(p.suffix + f".tmp{uuid.uuid4().hex[:6]}")
            tmp.write_bytes(data)
            os.replace(tmp, p)
            return path
        nbu = _notebookutils()  # pragma: no cover
        with tempfile.NamedTemporaryFile(delete=False) as fh:  # pragma: no cover
            fh.write(data)
            tmp_name = fh.name
        try:  # pragma: no cover
            nbu.fs.cp(f"file:{tmp_name}", path)
        finally:  # pragma: no cover
            os.unlink(tmp_name)
        return path  # pragma: no cover

    def write_text(self, path: str, text: str) -> str:
        return self.write_bytes(path, text.encode("utf-8"))

    def read_bytes(self, path: str) -> bytes:
        if self.kind == "local":
            return Path(path).read_bytes()
        nbu = _notebookutils()  # pragma: no cover
        with tempfile.TemporaryDirectory() as d:  # pragma: no cover
            local = f"{d}/f"
            nbu.fs.cp(path, f"file:{local}")
            return Path(local).read_bytes()

    def exists(self, path: str) -> bool:
        if self.kind == "local":
            return Path(path).exists()
        try:  # pragma: no cover
            return bool(_notebookutils().fs.exists(path))
        except Exception:  # pragma: no cover
            return False

    def list_dir(self, path: str) -> list[str]:
        """Immediate children (full paths). Missing directory -> []."""
        if self.kind == "local":
            p = Path(path)
            return sorted(str(c) for c in p.iterdir()) if p.exists() else []
        try:  # pragma: no cover
            return sorted(f.path.rstrip("/") for f in _notebookutils().fs.ls(path))
        except Exception:  # pragma: no cover
            return []

    def remove(self, path: str) -> None:
        if self.kind == "local":
            p = Path(path)
            if p.is_dir():
                shutil.rmtree(p)
            elif p.exists():
                p.unlink()
            return
        _notebookutils().fs.rm(path, True)  # pragma: no cover

    def table_exists(self, spark, layer: str, table: str) -> bool:
        from delta.tables import DeltaTable

        return DeltaTable.isDeltaTable(spark, self.table_path(layer, table))

    # ---- Delta IO ---------------------------------------------------------------------
    def read_table(self, spark, layer: str, table: str):
        return spark.read.format("delta").load(self.table_path(layer, table))

    def write_table(self, df, layer: str, table: str, mode: str = "append",
                    partition_columns: list[str] | None = None, merge_keys: list[str] | None = None,
                    replace_values: dict[str, list[Any]] | None = None) -> None:
        """Write ``df`` to a Delta table using one of: overwrite | append | merge | replace_partition."""
        from delta.tables import DeltaTable

        spark = df.sparkSession
        path = self.table_path(layer, table)
        exists = DeltaTable.isDeltaTable(spark, path)
        writer = df.write.format("delta").option("mergeSchema", "true")
        if partition_columns:
            writer = writer.partitionBy(*partition_columns)

        if mode == "overwrite" or (not exists and mode in ("merge", "replace_partition")):
            writer.mode("overwrite").option("overwriteSchema", "true").save(path)
        elif mode == "append":
            writer.mode("append").save(path)
        elif mode == "replace_partition":
            if not replace_values:
                raise ValueError("replace_partition requires replace_values")
            predicate = " AND ".join(
                f"{col} IN ({', '.join(_sql_literal(v) for v in vals)})" for col, vals in replace_values.items()
            )
            writer.mode("overwrite").option("replaceWhere", predicate).save(path)
        elif mode == "merge":
            if not merge_keys:
                raise ValueError("merge requires merge_keys")
            cond = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in merge_keys)
            (DeltaTable.forPath(spark, path).alias("t")
             .merge(df.alias("s"), cond)
             .whenMatchedUpdateAll()
             .whenNotMatchedInsertAll()
             .execute())
        else:
            raise ValueError(f"Unknown write mode '{mode}'")
        log.info("wrote %s.%s mode=%s", layer, table, mode)


def _sql_literal(v: Any) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"
