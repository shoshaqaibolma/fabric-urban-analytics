"""OpenAQ v3 connector (two-step API: locations -> sensors -> hourly/daily measurements).

This is an example of a *custom* connector plugin: the API needs discovery (find stations near a
point, keep sensors for selected pollutants) before measurements can be paged, which a purely
declarative connector cannot express. It reuses the generic pagination of ``rest_json``.

Options::

    base_url: https://api.openaq.org/v3
    coordinates: "40.7128,-74.0060"    # lat,lon
    radius_m: 25000                     # max 25 km in OpenAQ v3
    parameters: [pm25, no2, o3]
    aggregation: hours                  # hours | days  (endpoint /v3/sensors/{id}/<aggregation>)
    page_size: 1000                     # API maximum
    max_locations: 50
    window: {chunk_days: 31}
    headers: {X-API-Key: "{secret:openaq_api_key}"}
"""

from __future__ import annotations

import logging
from typing import Any

from . import register_connector
from .base import IngestWindow, LandedBatch, get_path
from .rest_json import RestJsonConnector, window_variables

log = logging.getLogger(__name__)


@register_connector("openaq_v3")
class OpenAQConnector(RestJsonConnector):
    def _paged(self, url: str, params: dict[str, Any]):
        headers = self.render(dict(self.options.get("headers") or {}), {})
        size = int(self.options.get("page_size", 1000))
        page = 1
        while True:
            resp = self.http_get(url, params={**params, "limit": size, "page": page}, headers=headers)
            if resp.status == 404:
                return
            resp.raise_for_status()
            results = get_path(resp.json(), "results") or []
            yield from results
            if len(results) < size or page >= self.max_pages:
                return
            page += 1

    def locations(self) -> list[dict[str, Any]]:
        base = self.options.get("base_url", "https://api.openaq.org/v3").rstrip("/")
        params = {"coordinates": self.options["coordinates"], "radius": self.options.get("radius_m", 25000)}
        locs = list(self._paged(f"{base}/locations", params))
        return locs[: int(self.options.get("max_locations", 100))]

    def fetch(self, window: IngestWindow) -> list[LandedBatch]:
        base = self.options.get("base_url", "https://api.openaq.org/v3").rstrip("/")
        agg = self.options.get("aggregation", "hours")
        wanted = set(self.options.get("parameters", ["pm25", "no2"]))
        batch = self.batch_id()
        files, total, watermark, part = [], 0, None, 0

        locations = self.locations()
        log.info("%s: %d locations within radius", self.source.name, len(locations))
        for loc in locations:
            coords = loc.get("coordinates") or {}
            for sensor in loc.get("sensors") or []:
                parameter = (sensor.get("parameter") or {})
                if parameter.get("name") not in wanted:
                    continue
                records = []
                for w in window.chunks((self.options.get("window") or {}).get("chunk_days", 31)):
                    v = window_variables(w)
                    params = {"datetime_from": v["start_ts"], "datetime_to": v["end_ts"]}
                    for m in self._paged(f"{base}/sensors/{sensor['id']}/{agg}", params):
                        period = m.get("period") or {}
                        summary = m.get("summary") or {}
                        coverage = m.get("coverage") or {}
                        records.append({
                            "location_id": loc.get("id"),
                            "location_name": loc.get("name"),
                            "locality": loc.get("locality"),
                            "country_code": get_path(loc, "country.code"),
                            "timezone": loc.get("timezone"),
                            "latitude": coords.get("latitude"),
                            "longitude": coords.get("longitude"),
                            "sensor_id": sensor.get("id"),
                            "parameter": parameter.get("name"),
                            "units": parameter.get("units"),
                            "value": m.get("value"),
                            "period_label": period.get("label"),
                            "datetime_from_utc": get_path(period, "datetimeFrom.utc"),
                            "datetime_from_local": get_path(period, "datetimeFrom.local"),
                            "datetime_to_utc": get_path(period, "datetimeTo.utc"),
                            "summary_min": summary.get("min"),
                            "summary_max": summary.get("max"),
                            "summary_avg": summary.get("avg"),
                            "summary_sd": summary.get("sd"),
                            "coverage_percent": coverage.get("percentComplete"),
                        })
                if records:
                    files.append(self.write_jsonl(batch, records, part))
                    part += 1
                    total += len(records)
                    wm = max(str(r["datetime_from_utc"]) for r in records if r["datetime_from_utc"])
                    watermark = max(watermark, wm) if watermark else wm
        if not files:
            return []
        return [LandedBatch(self.source.name, batch, files, "json", record_count=total,
                            watermark=(watermark or window.end.isoformat())[:10],
                            meta={"locations": len(locations)})]
