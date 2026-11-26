"""Expand the Grafana macros used by the dashboard so its SQL can be executed in tests."""

import json
import re
from pathlib import Path

DASHBOARD = Path(__file__).resolve().parents[2] / "integrations/weather_tsdb/grafana/dashboards/weather_mobility.json"


def expand(sql: str, boroughs=("Manhattan", "Queens")) -> str:
    sql = re.sub(r"\$__timeFilter\((\w+)\)", r"\1 BETWEEN '2025-01-01T00:00:00Z' AND '2025-04-01T00:00:00Z'", sql)
    sql = re.sub(r"\$__timeGroupAlias\((\w+),\s*\$__interval\)", r"date_trunc('hour', \1) AS time", sql)
    return sql.replace("$borough", ", ".join(f"'{b}'" for b in boroughs))


def dashboard_queries() -> list[tuple[str, str]]:
    d = json.loads(DASHBOARD.read_text())
    out = [(p["title"], t["rawSql"]) for p in d["panels"] for t in p["targets"]]
    out += [("variable:" + v["name"], v["query"]) for v in d["templating"]["list"]]
    out += [("annotation:" + a["name"], a["target"]["rawSql"]) for a in d["annotations"]["list"]]
    return out
