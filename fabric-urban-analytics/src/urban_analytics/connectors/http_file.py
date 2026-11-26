"""Download whole files over HTTP (e.g. monthly TLC Parquet files, lookup CSVs)."""

from __future__ import annotations

import logging

from . import register_connector
from .base import Connector, IngestWindow, LandedBatch

log = logging.getLogger(__name__)

NOT_PUBLISHED = (403, 404)  # CloudFront/S3 answers 403 for objects that do not exist (yet)


@register_connector("http_file")
class HttpFileConnector(Connector):
    """Options:

    url_template: URL with ``{year}`` / ``{month:02d}`` placeholders (month partitioning) or a plain URL
    filename:     landed file name template (defaults to URL basename)
    partition_by: ``month`` (one batch per month in the window) | ``none`` (single snapshot file)
    format:       parquet | csv | json
    """

    def plan(self, window: IngestWindow) -> list[dict]:
        """Files to acquire for ``window`` (already loaded months are skipped unless ``force``).

        Used by :meth:`fetch` and by the Fabric pipeline ``PL_Ingest_NYC_Taxi`` (through
        ``NB_10_Ingest_Bronze`` in ``plan`` mode) to drive its ForEach + Copy activities.
        """
        if self.options.get("partition_by", "none") == "month":
            from ..ops import loaded_periods

            loaded = set() if self.ctx.params.get("force") else loaded_periods(self.ctx, self.source.name)
            targets = [({"year": y, "month": m}, f"{y}-{m:02d}") for y, m in window.months()]
            targets = [(v, p) for v, p in targets if p not in loaded]
        else:
            from .rest_json import window_variables

            targets = [(window_variables(window), None)]
        out = []
        for variables, period in targets:
            url = self.render(self.options["url_template"], variables)
            filename = self.render(self.options.get("filename", url.rsplit("/", 1)[-1].split("?")[0]), variables)
            folder = period or f"snapshot_{self.ctx.run_date:%Y%m%d}"
            base, _, rel = url.partition("://")[2].partition("/")
            out.append({"url": url, "base_url": f"{url.split('://')[0]}://{base}", "relative_url": rel,
                        "period": period, "folder": folder, "file": filename,
                        "landing_folder": f"landing/{self.source.name}/{folder}"})
        return out

    def fetch(self, window: IngestWindow) -> list[LandedBatch]:
        fmt = self.options.get("format", "parquet")
        batches = []
        for item in self.plan(window):
            resp = self.http_get(item["url"])
            if resp.status in NOT_PUBLISHED:
                log.info("%s: %s not available yet (HTTP %s) - skipping", self.source.name, item["url"], resp.status)
                continue
            resp.raise_for_status()
            path = self.ctx.lake.write_bytes(self.landing_path(item["folder"], item["file"]), resp.content)
            batches.append(LandedBatch(self.source.name, f"{item['folder']}_{self.ctx.run_id}", [path], fmt,
                                       period=item["period"], watermark=item["period"] or window.end.isoformat(),
                                       meta={"url": item["url"], "bytes": len(resp.content)}))
        return batches
