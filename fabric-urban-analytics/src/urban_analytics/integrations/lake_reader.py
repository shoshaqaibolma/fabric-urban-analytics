"""Read lakehouse Delta tables from outside Fabric (OneLake ADLS-compatible endpoint) or local disk.

OneLake access uses a service principal (AZURE_TENANT_ID / AZURE_CLIENT_ID / AZURE_CLIENT_SECRET)
that has at least *Viewer* (read) permission on the workspace. Paths are resolved from the same
environment YAML the Spark jobs use, so there is a single source of truth for locations.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
from typing import Any

from ..config import load_config
from ..lake import Lake

log = logging.getLogger(__name__)


class LakeReader:
    def __init__(self, env: str | None = None, base_dir=None):
        from ..context import REPO_ROOT

        self.cfg = load_config(env)
        self.lake = Lake(self.cfg.env.storage, self.cfg.env.lakehouses,
                         base_dir=base_dir or os.environ.get("UA_BASE_DIR") or REPO_ROOT)

    def storage_options(self) -> dict[str, str]:
        if self.lake.kind == "local":
            return {}
        opts = {"use_fabric_endpoint": "true"}
        if os.environ.get("AZURE_CLIENT_SECRET"):
            opts.update({"azure_tenant_id": os.environ["AZURE_TENANT_ID"],
                         "azure_client_id": os.environ["AZURE_CLIENT_ID"],
                         "azure_client_secret": os.environ["AZURE_CLIENT_SECRET"]})
        else:  # e.g. managed identity / az login token provided by the platform
            from azure.identity import DefaultAzureCredential

            token = DefaultAzureCredential().get_token("https://storage.azure.com/.default").token
            opts["bearer_token"] = token
        return opts

    def table_uri(self, layer: str, table: str) -> str:
        return self.lake.table_path(layer, table)

    def exists(self, layer: str, table: str) -> bool:
        from deltalake import DeltaTable

        try:
            DeltaTable(self.table_uri(layer, table), storage_options=self.storage_options())
            return True
        except Exception:
            return False

    def dataset(self, layer: str, table: str):
        from deltalake import DeltaTable

        return DeltaTable(self.table_uri(layer, table), storage_options=self.storage_options()).to_pyarrow_dataset()

    def read(self, layer: str, table: str, columns: list[str] | None = None, filter_expr: Any = None):
        """Return a pandas DataFrame (column projection + predicate push-down via pyarrow)."""
        ds = self.dataset(layer, table)
        cols = [c for c in columns if c in ds.schema.names] if columns else None
        return ds.to_table(columns=cols, filter=filter_expr).to_pandas()

    def read_recent(self, layer: str, table: str, date_column: str | None, recent_days: int | None,
                    columns: list[str] | None = None, max_rows: int | None = None):
        """Rows from the last ``recent_days`` of available data (relative to max(date_column))."""
        import pyarrow.compute as pc
        import pyarrow.dataset as pads

        ds = self.dataset(layer, table)
        scope = "full table"
        flt = None
        if date_column and recent_days and date_column in ds.schema.names:
            mx = pc.max(ds.to_table(columns=[date_column])[date_column]).as_py()
            if mx is not None:
                start = (mx.date() if isinstance(mx, dt.datetime) else mx) - dt.timedelta(days=int(recent_days) - 1)
                field_type = ds.schema.field(date_column).type
                if str(field_type).startswith("timestamp"):
                    tz = getattr(field_type, "tz", None)
                    start_v = dt.datetime.combine(start, dt.time(), tzinfo=dt.timezone.utc if tz else None)
                else:
                    start_v = start
                flt = pads.field(date_column) >= start_v
                scope = f"{start}..{mx.date() if isinstance(mx, dt.datetime) else mx}"
        df = self.read(layer, table, columns=columns, filter_expr=flt)
        if max_rows and len(df) > max_rows:
            df = df.sample(n=max_rows, random_state=7)
            scope += f" (sample {max_rows:,})"
        return df, scope
