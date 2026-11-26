#!/usr/bin/env python
"""Build dashboards/weather_mobility.json (dashboard-as-code; run after editing panels)."""

import json
from pathlib import Path

DS = {"type": "grafana-postgresql-datasource", "uid": "tsdb"}
B = "borough IN ($borough)"
_id = iter(range(1, 100))


def target(sql, fmt="time_series", ref="A"):
    return {"refId": ref, "datasource": DS, "editorMode": "code", "format": fmt, "rawQuery": True, "rawSql": sql}


def panel(title, typ, gridpos, targets, desc="", field=None, options=None, overrides=None):
    return {"id": next(_id), "type": typ, "title": title, "description": desc, "datasource": DS,
            "gridPos": dict(zip("xywh", gridpos, strict=False)), "targets": targets,
            "fieldConfig": {"defaults": field or {}, "overrides": overrides or []}, "options": options or {}}


def stat(title, sql, x, unit, decimals=1, desc="", color="blue"):
    return panel(title, "stat", (x, 0, 4, 4), [target(sql, "table")], desc,
                 {"unit": unit, "decimals": decimals, "color": {"mode": "fixed", "fixedColor": color}},
                 {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                  "colorMode": "background", "graphMode": "none", "textMode": "value"})


def axis_right(name, unit, color):
    return {"matcher": {"id": "byName", "options": name},
            "properties": [{"id": "custom.axisPlacement", "value": "right"}, {"id": "unit", "value": unit},
                           {"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}


panels = [
    stat("Avg temperature", f"SELECT avg(temperature_c) FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B}",
         0, "celsius", color="orange"),
    stat("Total precipitation", f"SELECT sum(precipitation_mm) / greatest(count(DISTINCT borough), 1) FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B}",
         4, "lengthmm", desc="Average over the selected boroughs", color="blue"),
    stat("Taxi trips", f"SELECT sum(taxi_trips) FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B}",
         8, "short", 0, color="green"),
    stat("Avg PM2.5", f"SELECT avg(pm25_ugm3) FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B}",
         12, "conµgm3", color="purple"),
    stat("Rainy hours", f"SELECT 100.0 * avg(CASE WHEN is_precipitating THEN 1 ELSE 0 END) FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B}",
         16, "percent", color="dark-blue"),
    panel("Last sync", "stat", (20, 0, 4, 4),
          [target("SELECT finished_at AS time, rows_upserted, status FROM sync_runs ORDER BY id DESC LIMIT 1", "table")],
          "Most recent run of the OneLake -> TimescaleDB sync job",
          {"unit": "dateTimeFromNow"}, {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "/^time$/"},
                                         "textMode": "value", "colorMode": "none", "graphMode": "none"}),
    panel("Temperature vs taxi demand", "timeseries", (0, 4, 12, 9),
          [target(f"SELECT $__timeGroupAlias(time, $__interval), avg(temperature_c) AS \"temperature °C\", "
                  f"sum(taxi_trips) AS \"taxi trips\" FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B} "
                  "GROUP BY 1 ORDER BY 1")],
          "Hourly (or $__interval) temperature and pickups in the selected boroughs",
          {"unit": "celsius", "custom": {"lineWidth": 1, "fillOpacity": 0}},
          overrides=[axis_right("taxi trips", "short", "green")]),
    panel("Precipitation vs demand index", "timeseries", (12, 4, 12, 9),
          [target(f"SELECT $__timeGroupAlias(time, $__interval), avg(precipitation_mm) AS \"precipitation mm\", "
                  f"avg(demand_index) AS \"demand index\" FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B} "
                  "GROUP BY 1 ORDER BY 1")],
          "Demand index = trips relative to the typical value for that borough, weekday and hour (1.0 = typical)",
          {"unit": "lengthmm", "custom": {"drawStyle": "bars", "fillOpacity": 60}},
          overrides=[{"matcher": {"id": "byName", "options": "demand index"},
                      "properties": [{"id": "custom.drawStyle", "value": "line"},
                                     {"id": "custom.axisPlacement", "value": "right"}, {"id": "unit", "value": "none"},
                                     {"id": "color", "value": {"mode": "fixed", "fixedColor": "green"}}]}]),
    panel("PM2.5 vs wind speed", "timeseries", (0, 13, 12, 8),
          [target(f"SELECT $__timeGroupAlias(time, $__interval), avg(pm25_ugm3) AS \"PM2.5 µg/m³\", "
                  f"avg(wind_speed_kmh) AS \"wind km/h\" FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B} "
                  "GROUP BY 1 ORDER BY 1")],
          "Wind disperses pollutants: expect an inverse relationship",
          {"unit": "conµgm3", "custom": {"lineWidth": 1}},
          overrides=[axis_right("wind km/h", "velocitykmh", "blue")]),
    panel("Demand index by weather category", "barchart", (12, 13, 6, 8),
          [target(f"SELECT weather_category, round(avg(demand_index)::numeric, 3) AS \"demand index\", count(*) AS hours "
                  f"FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B} AND demand_index IS NOT NULL "
                  "GROUP BY 1 ORDER BY 2 DESC", "table")],
          options={"orientation": "horizontal", "xField": "weather_category", "showValue": "auto"},
          overrides=[{"matcher": {"id": "byName", "options": "hours"}, "properties": [{"id": "custom.hideFrom", "value": {"viz": True, "legend": True, "tooltip": False}}]}]),
    panel("Avg trips per hour by temperature band", "barchart", (18, 13, 6, 8),
          [target(f"SELECT temperature_band, round(avg(taxi_trips)::numeric, 1) AS \"avg trips / hour\" "
                  f"FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B} AND taxi_trips IS NOT NULL "
                  "GROUP BY 1 ORDER BY min(temperature_c)", "table")],
          options={"xField": "temperature_band", "showValue": "auto"}),
    panel("Correlations by borough", "table", (0, 21, 12, 7),
          [target("SELECT borough, "
                  "round(corr(temperature_c, taxi_trips)::numeric, 3) AS \"temp ~ trips\", "
                  "round(corr(precipitation_mm, demand_index)::numeric, 3) AS \"rain ~ demand idx\", "
                  "round(corr(taxi_trips, pm25_ugm3)::numeric, 3) AS \"trips ~ PM2.5\", "
                  "round(corr(wind_speed_kmh, pm25_ugm3)::numeric, 3) AS \"wind ~ PM2.5\", "
                  "count(*) AS hours "
                  f"FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B} GROUP BY 1 ORDER BY 1", "table")],
          "Pearson correlation over the selected time range (hourly grain)",
          {"custom": {"cellOptions": {"type": "color-background", "mode": "gradient"}}, "min": -1, "max": 1,
           "color": {"mode": "continuous-RdYlGr"}},
          overrides=[{"matcher": {"id": "byName", "options": "hours"},
                      "properties": [{"id": "custom.cellOptions", "value": {"type": "auto"}}]},
                     {"matcher": {"id": "byName", "options": "borough"},
                      "properties": [{"id": "custom.cellOptions", "value": {"type": "auto"}}]}]),
    panel("Daily trips & temperature (continuous aggregate)", "timeseries", (12, 21, 12, 7),
          [target(f"SELECT day AS time, sum(taxi_trips) AS \"daily trips\", avg(avg_temperature_c) AS \"avg temp °C\" "
                  f"FROM weather_mobility_daily WHERE $__timeFilter(day) AND {B} GROUP BY 1 ORDER BY 1")],
          "Served from the weather_mobility_daily TimescaleDB continuous aggregate",
          {"unit": "short", "custom": {"drawStyle": "bars", "fillOpacity": 50}},
          overrides=[{"matcher": {"id": "byName", "options": "avg temp °C"},
                      "properties": [{"id": "custom.drawStyle", "value": "line"}, {"id": "unit", "value": "celsius"},
                                     {"id": "custom.axisPlacement", "value": "right"},
                                     {"id": "color", "value": {"mode": "fixed", "fixedColor": "orange"}}]}]),
    panel("Hour-of-day profile: dry vs precipitation", "timeseries", (0, 28, 12, 7),
          [target("SELECT make_timestamp(2000, 1, 1, hour, 0, 0) AS time, "
                  "avg(taxi_trips) FILTER (WHERE NOT is_precipitating) AS \"dry\", "
                  "avg(taxi_trips) FILTER (WHERE is_precipitating) AS \"precipitation\" "
                  f"FROM weather_mobility_hourly WHERE $__timeFilter(time) AND {B} GROUP BY hour ORDER BY 1")],
          "Average pickups per hour of day (NYC local time); x axis shows the hour only",
          {"unit": "short", "custom": {"drawStyle": "bars", "fillOpacity": 60}},
          options={"tooltip": {"mode": "multi"}}),
    panel("Sync job runs", "table", (12, 28, 12, 7),
          [target("SELECT finished_at, status, rows_read, rows_upserted, watermark, message FROM sync_runs "
                  "ORDER BY id DESC LIMIT 20", "table")]),
]
# the hour-of-day panel uses a fake date for the x axis -> keep it independent of the dashboard time range
panels[-2]["timeFrom"] = None
panels[-2]["hideTimeOverride"] = True
panels[-2]["fieldConfig"]["defaults"]["custom"]["axisLabel"] = "hour of day"

dashboard = {
    "uid": "weather-mobility", "title": "NYC Weather × Mobility × Air Quality", "tags": ["urban-analytics", "weather"],
    "timezone": "America/New_York", "schemaVersion": 39, "version": 1, "editable": False, "graphTooltip": 1,
    "time": {"from": "2025-01-01T00:00:00.000Z", "to": "2025-04-01T00:00:00.000Z"},
    "refresh": "1h",
    "templating": {"list": [{
        "name": "borough", "label": "Borough", "type": "query", "datasource": DS, "multi": True, "includeAll": True,
        "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
        "query": "SELECT DISTINCT borough FROM weather_mobility_hourly ORDER BY 1",
        "definition": "SELECT DISTINCT borough FROM weather_mobility_hourly ORDER BY 1", "refresh": 1}]},
    "annotations": {"list": [{"name": "Sync failures", "datasource": DS, "enable": True, "iconColor": "red",
                              "target": {"rawQuery": True, "format": "table", "editorMode": "code", "refId": "Anno",
                                         "rawSql": "SELECT finished_at AS time, message AS text FROM sync_runs "
                                                   "WHERE status <> 'success' AND $__timeFilter(finished_at)"}}]},
    "panels": panels,
}
out = Path(__file__).parent / "dashboards" / "weather_mobility.json"
out.write_text(json.dumps(dashboard, indent=2, ensure_ascii=False) + "\n")
print("wrote", out)
