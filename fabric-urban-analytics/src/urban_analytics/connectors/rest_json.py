"""Generic paginated JSON REST connector - configured entirely from YAML.

Handles the World Bank API (page/pages envelope), Open-Meteo (columnar arrays), and most
"list of records" APIs. Example (see ``conf/sources/*.yml`` for real ones)::

    connector: rest_json
    options:
      url: "https://api.example.com/v1/{city}/readings"
      params: {from: "{start}", to: "{end}", limit: 1000}
      iterate: {city: [nyc, boston]}          # cartesian product -> one request series each
      window: {chunk_days: 31}                # split the ingest window into chunks
      pagination: {type: page_number, page_param: page, size_param: limit, size: 1000,
                   total_pages_path: "meta.pages"}   # or rely on "fewer than size" to stop
      records_path: "results"                 # where records live in the response
      record_format: rows                     # rows | columnar (dict of equally long arrays)
      envelope_fields: {lat: latitude}        # copy response-level fields into each record
      add_fields: {city: "{city}"}            # constant (templated) fields
      watermark_field: date                   # max(record[field]) -> stored as ingest watermark
"""

from __future__ import annotations

import datetime as dt
import logging
from typing import Any

from . import register_connector
from .base import Connector, IngestWindow, LandedBatch, flatten, get_path

log = logging.getLogger(__name__)


def window_variables(w: IngestWindow) -> dict[str, Any]:
    return {
        "start": w.start.isoformat(), "end": w.end.isoformat(),
        "start_year": w.start.year, "end_year": w.end.year,
        "start_ts": f"{w.start.isoformat()}T00:00:00Z",
        "end_ts": f"{(w.end + dt.timedelta(days=1)).isoformat()}T00:00:00Z",
    }


@register_connector("rest_json")
class RestJsonConnector(Connector):
    max_pages = 10_000

    # ----------------------------------------------------------------------------------
    def fetch(self, window: IngestWindow) -> list[LandedBatch]:
        windows = window.chunks((self.options.get("window") or {}).get("chunk_days"))
        batch = self.batch_id()
        files, total, watermark = [], 0, None
        part = 0
        for combo in self.iterate_combinations():
            for w in windows:
                variables = {**window_variables(w), **combo}
                records = list(self.fetch_records(variables))
                if not records:
                    continue
                files.append(self.write_jsonl(batch, records, part))
                part += 1
                total += len(records)
                wm_field = self.options.get("watermark_field")
                if wm_field:
                    vals = [str(r[wm_field]) for r in records if r.get(wm_field) is not None]
                    if vals:
                        watermark = max([watermark, max(vals)] if watermark else vals)
        if not files:
            return []
        return [LandedBatch(self.source.name, batch, files, "json", period=None, record_count=total,
                            watermark=watermark or window.end.isoformat(),
                            meta={"window": [window.start.isoformat(), window.end.isoformat()]})]

    # ----------------------------------------------------------------------------------
    def fetch_records(self, variables: dict[str, Any]):
        url = self.render(self.options["url"], variables)
        params = self.render(dict(self.options.get("params") or {}), variables)
        headers = self.render(dict(self.options.get("headers") or {}), variables)
        pag = self.options.get("pagination") or {"type": "none"}
        ptype = pag.get("type", "none")
        page = pag.get("start", 1)
        offset = 0
        size = pag.get("size")
        if size and pag.get("size_param"):
            params[pag["size_param"]] = size

        for _ in range(self.max_pages):
            if ptype == "page_number":
                params[pag.get("page_param", "page")] = page
            elif ptype == "offset":
                params[pag.get("offset_param", "offset")] = offset
            resp = self.http_get(url, params=params, headers=headers)
            if resp.status == 404 and self.options.get("allow_404", False):
                return
            resp.raise_for_status()
            body = resp.json()
            records = self.extract(body, variables)
            yield from records

            if ptype == "none":
                return
            total_pages = get_path(body, pag.get("total_pages_path")) if pag.get("total_pages_path") else None
            if total_pages is not None:
                if page >= int(total_pages):
                    return
            elif size is None or len(records) < int(size):
                return
            page += 1
            offset += len(records)
        raise RuntimeError(f"{self.source.name}: pagination exceeded {self.max_pages} pages for {url}")

    def extract(self, body: Any, variables: dict[str, Any]) -> list[dict[str, Any]]:
        data = get_path(body, self.options.get("records_path"))
        if data is None:
            return []
        if self.options.get("record_format", "rows") == "columnar":
            keys = list(data)
            n = len(data[keys[0]]) if keys else 0
            rows = [{k: data[k][i] for k in keys} for i in range(n)]
        else:
            rows = list(data) if isinstance(data, list) else [data]
        envelope = {dst: get_path(body, src) for dst, src in (self.options.get("envelope_fields") or {}).items()}
        extra = self.render(dict(self.options.get("add_fields") or {}), variables)
        do_flatten = self.options.get("flatten", True)
        out = []
        for r in rows:
            if not isinstance(r, dict):
                r = {"value": r}
            rec = flatten(r) if do_flatten else dict(r)
            rec.update(envelope)
            rec.update(extra)
            out.append(rec)
        return out
