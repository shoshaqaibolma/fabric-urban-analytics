# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# ## NB_60 Semantic model & report
# Builds the Direct Lake semantic model **SM_UrbanAnalytics** on `WH_Gold` (dw.* star schema + `sec.BoroughAccess`)
# with relationships, measures and the optional dynamic RLS role `BoroughViewer`, then publishes the 4-page report
# **RPT_UrbanAnalytics** (Mobility, Air Quality, Mobility vs AQ, Economic Impact). Re-runnable: both items are overwritten.
# Run after `PL_Master_Daily` has loaded the warehouse. Role members are assigned in the semantic model's security settings.
# Needs no extra packages: the model (TMSL model.bim) and the report (PBIR pages/visuals) are pushed with the Fabric REST API via sempy.
# First run only: create a blank report RPT_Template_Blank from the model in the UI (theme seed), see cell 2.

# CELL ********************

# Builds the Direct Lake semantic model SM_UrbanAnalytics on WH_Gold (dw.* star schema + sec.BoroughAccess),
# with relationships, measures and an optional dynamic RLS role by borough. Re-runnable (updates the model in place).
# Uses only sempy + the Fabric REST API (no extra packages), so it also runs where PyPI is not reachable.
import json
import time
import sempy.fabric as fabric
import base64
import com.microsoft.spark.fabric

WS, WH, SM = "UrbanAnalytics-Dev", "WH_Gold", "SM_UrbanAnalytics"
TABLES = {"DimDate": "dw", "DimZone": "dw", "DimLocation": "dw", "DimGDP": "dw", "FactTaxiDaily": "dw", "FactTaxiHourly": "dw", "FactAirQualityDaily": "dw", "FactWeatherDaily": "dw", "MartMobilityAirQualityDaily": "dw", "MartRevenueFxMonthly": "dw", "BoroughAccess": "sec"}
TYPES = {"string": "String", "int": "Int64", "bigint": "Int64", "smallint": "Int64", "tinyint": "Int64", "double": "Double", "float": "Double", "boolean": "Boolean", "date": "DateTime", "timestamp": "DateTime"}
dtype = lambda t: "Double" if t.startswith("decimal") else TYPES.get(t, "String")
schemas = {t: spark.read.synapsesql(f"{WH}.{s}.{t}").dtypes for t, s in TABLES.items()}
for t, cols in schemas.items(): print(t, len(cols), "columns")

client = fabric.FabricRestClient()
ws_id = fabric.resolve_workspace_id(WS)
wh = next(w for w in client.get(f"v1/workspaces/{ws_id}/warehouses").json()["value"] if w["displayName"] == WH)
EXPR = f'let\n    database = Sql.Database("{wh["properties"]["connectionString"]}", "{wh["id"]}")\nin\n    database'

RELS = [("FactTaxiDaily", "date_key", "DimDate", "date_key"), ("FactTaxiDaily", "pu_location_id", "DimZone", "zone_key"), ("FactTaxiHourly", "date_key", "DimDate", "date_key"), ("FactAirQualityDaily", "date_key", "DimDate", "date_key"), ("FactAirQualityDaily", "location_id", "DimLocation", "location_id"), ("FactWeatherDaily", "date_key", "DimDate", "date_key"), ("MartMobilityAirQualityDaily", "date_key", "DimDate", "date_key")]

PEARSON = "VAR t = FILTER(MartMobilityAirQualityDaily, NOT ISBLANK(MartMobilityAirQualityDaily[{y}]) && NOT ISBLANK(MartMobilityAirQualityDaily[taxi_trips])) VAR n = COUNTROWS(t) VAR mx = AVERAGEX(t, MartMobilityAirQualityDaily[taxi_trips]) VAR my = AVERAGEX(t, MartMobilityAirQualityDaily[{y}]) VAR cv = SUMX(t, (MartMobilityAirQualityDaily[taxi_trips] - mx) * (MartMobilityAirQualityDaily[{y}] - my)) VAR sx = SQRT(SUMX(t, (MartMobilityAirQualityDaily[taxi_trips] - mx) ^ 2)) VAR sy = SQRT(SUMX(t, (MartMobilityAirQualityDaily[{y}] - my) ^ 2)) RETURN IF(n >= 10, DIVIDE(cv, sx * sy))"
AQ = "CALCULATE(AVERAGE(FactAirQualityDaily[avg_value]), FactAirQualityDaily[parameter] = \"{p}\")"
MEASURES = []
MEASURES.append(("FactTaxiDaily", "Trips", "SUM(FactTaxiDaily[trip_count])", "#,0"))
MEASURES.append(("FactTaxiDaily", "Revenue USD", "SUM(FactTaxiDaily[total_amount_usd])", "\\$#,0"))
MEASURES.append(("FactTaxiDaily", "Revenue EUR", "SUM(FactTaxiDaily[total_amount_eur])", "#,0 €"))
MEASURES.append(("FactTaxiDaily", "Avg Fare USD", "DIVIDE(SUM(FactTaxiDaily[total_fare_usd]), [Trips])", "\\$#,0.00"))
MEASURES.append(("FactTaxiDaily", "Avg Fare EUR", "DIVIDE(SUM(FactTaxiDaily[total_fare_eur]), [Trips])", "#,0.00 €"))
MEASURES.append(("FactTaxiDaily", "Avg Trips per Day", "AVERAGEX(VALUES(DimDate[date]), [Trips])", "#,0"))
MEASURES.append(("FactTaxiDaily", "Avg Distance mi", "DIVIDE(SUM(FactTaxiDaily[total_distance_mi]), [Trips])", "#,0.00"))
MEASURES.append(("FactAirQualityDaily", "PM2.5 µg/m³", AQ.format(p="pm25"), "#,0.0"))
MEASURES.append(("FactAirQualityDaily", "NO2 ppb", AQ.format(p="no2"), "#,0.0"))
MEASURES.append(("FactAirQualityDaily", "O3 ppb", AQ.format(p="o3"), "#,0.0"))
MEASURES.append(("FactAirQualityDaily", "PM2.5 WHO Exceedance %", "DIVIDE(CALCULATE(COUNTROWS(FactAirQualityDaily), FactAirQualityDaily[parameter] = \"pm25\", FactAirQualityDaily[exceeds_who_guideline] = TRUE()), CALCULATE(COUNTROWS(FactAirQualityDaily), FactAirQualityDaily[parameter] = \"pm25\"))", "0.0%"))
MEASURES.append(("FactAirQualityDaily", "Stations", "DISTINCTCOUNT(FactAirQualityDaily[location_id])", "#,0"))
MEASURES.append(("MartMobilityAirQualityDaily", "MAQ Trips", "SUM(MartMobilityAirQualityDaily[taxi_trips])", "#,0"))
MEASURES.append(("MartMobilityAirQualityDaily", "MAQ PM2.5", "AVERAGE(MartMobilityAirQualityDaily[pm25_avg_ugm3])", "#,0.0"))
MEASURES.append(("MartMobilityAirQualityDaily", "MAQ NO2", "AVERAGE(MartMobilityAirQualityDaily[no2_avg_ppb])", "#,0.0"))
MEASURES.append(("MartMobilityAirQualityDaily", "MAQ Avg Temp °C", "AVERAGE(MartMobilityAirQualityDaily[avg_temperature_c])", "#,0.0"))
MEASURES.append(("MartMobilityAirQualityDaily", "Corr Trips vs PM2.5", PEARSON.format(y="pm25_avg_ugm3"), "0.00"))
MEASURES.append(("MartMobilityAirQualityDaily", "Corr Trips vs NO2", PEARSON.format(y="no2_avg_ppb"), "0.00"))
MEASURES.append(("MartMobilityAirQualityDaily", "Days with AQ data", "CALCULATE(DISTINCTCOUNT(MartMobilityAirQualityDaily[date]), NOT ISBLANK(MartMobilityAirQualityDaily[pm25_avg_ugm3]))", "#,0"))
MEASURES.append(("MartRevenueFxMonthly", "Revenue per Trip USD", "DIVIDE(SUM(MartRevenueFxMonthly[revenue_usd]), SUM(MartRevenueFxMonthly[trip_count]))", "\\$#,0.00"))
MEASURES.append(("MartRevenueFxMonthly", "Revenue per Trip EUR", "DIVIDE(SUM(MartRevenueFxMonthly[revenue_eur]), SUM(MartRevenueFxMonthly[trip_count]))", "#,0.00 €"))
MEASURES.append(("MartRevenueFxMonthly", "FX Effect EUR", "SUM(MartRevenueFxMonthly[fx_effect_eur])", "#,0 €"))
MEASURES.append(("MartRevenueFxMonthly", "Avg USD per EUR", "AVERAGE(MartRevenueFxMonthly[avg_usd_per_eur])", "0.0000"))
MEASURES.append(("MartRevenueFxMonthly", "Monthly Revenue USD", "SUM(MartRevenueFxMonthly[revenue_usd])", "\\$#,0"))
MEASURES.append(("MartRevenueFxMonthly", "Revenue ppm of GDP", "AVERAGE(MartRevenueFxMonthly[annualised_revenue_ppm_of_gdp])", "#,0.0"))
# Dynamic RLS mirroring the warehouse policy sec.BoroughFilter: a user sees boroughs mapped to their UPN in sec.BoroughAccess ('*' = all).
ALLOWED = "VAR b = CALCULATETABLE(VALUES(BoroughAccess[borough]), BoroughAccess[user_principal_name] = USERPRINCIPALNAME()) RETURN \"*\" IN b || {t}[borough] IN b"
RLS = ["DimZone", "DimLocation", "FactTaxiHourly", "FactAirQualityDaily", "FactWeatherDaily", "MartMobilityAirQualityDaily"]

b64 = lambda s: base64.b64encode(s.encode("utf-8")).decode("ascii")
TMSL = {"string": "string", "int": "int64", "bigint": "int64", "smallint": "int64", "tinyint": "int64", "double": "double", "float": "double", "boolean": "boolean", "date": "dateTime", "timestamp": "dateTime"}
tmsl = lambda t: "decimal" if t.startswith("decimal") else TMSL.get(t, "string")


def lro(resp):
    if resp.status_code == 202:
        loc = resp.headers["Location"]
        while True:
            time.sleep(int(resp.headers.get("Retry-After", 3)))
            op = client.get(loc).json()
            if op.get("status") in ("Succeeded", "Failed"):
                break
        if op["status"] == "Failed":
            raise RuntimeError(op)
        return op
    if resp.status_code >= 400:
        raise RuntimeError(f"{resp.status_code}: {resp.text[:2000]}")
    return resp.json() if resp.content else {}


def upsert(kind, name, parts):
    body = {"definition": {"parts": [{"path": p, "payload": b64(c), "payloadType": "InlineBase64"} for p, c in parts.items()]}}
    found = [i for i in client.get(f"v1/workspaces/{ws_id}/{kind}").json()["value"] if i["displayName"] == name]
    if found:
        lro(client.post(f"v1/workspaces/{ws_id}/{kind}/{found[0]['id']}/updateDefinition", json=body))
    else:
        lro(client.post(f"v1/workspaces/{ws_id}/{kind}", json={"displayName": name, **body}))
    return next(i["id"] for i in client.get(f"v1/workspaces/{ws_id}/{kind}").json()["value"] if i["displayName"] == name)


tables = []
for t, s in TABLES.items():
    cols = [{"name": c, "dataType": tmsl(ty), "sourceColumn": c, "summarizeBy": "none", "isHidden": c.endswith("_key") and t.startswith(("Fact", "Mart"))} for c, ty in schemas[t]]
    ms = [{"name": n, "expression": e, "formatString": f} for tt, n, e, f in MEASURES if tt == t]
    tables.append({"name": t, "isHidden": t == "BoroughAccess", "columns": cols, "measures": ms, "partitions": [{"name": t, "mode": "directLake", "source": {"type": "entity", "entityName": t, "schemaName": s, "expressionSource": "DatabaseQuery"}}]})
rels = [{"name": f"{f}_{fc}_{d}", "fromTable": f, "fromColumn": fc, "toTable": d, "toColumn": dc} for f, fc, d, dc in RELS]
perms = [{"name": "BoroughAccess", "filterExpression": "BoroughAccess[user_principal_name] = USERPRINCIPALNAME()"}] + [{"name": t, "filterExpression": ALLOWED.format(t=t)} for t in RLS]
roles = [{"name": "BoroughViewer", "modelPermission": "read", "description": "Rows limited to boroughs mapped to the user in sec.BoroughAccess ('*' = all)", "tablePermissions": perms}]
bim = {"compatibilityLevel": 1604, "model": {"culture": "en-US", "defaultPowerBIDataSourceVersion": "powerBI_V3", "expressions": [{"name": "DatabaseQuery", "kind": "m", "expression": EXPR}], "tables": tables, "relationships": rels, "roles": roles}}
sm_id = upsert("semanticModels", SM, {"model.bim": json.dumps(bim), "definition.pbism": json.dumps({"version": "1.0"})})
print("semantic model", SM, sm_id)
fabric.refresh_dataset(dataset=SM, workspace=WS)
time.sleep(45)
display(fabric.evaluate_dax(SM, 'EVALUATE ROW("Trips", [Trips], "Revenue EUR", [Revenue EUR], "Avg Fare EUR", [Avg Fare EUR], "Rev/Trip EUR", [Revenue per Trip EUR], "PM2.5", [PM2.5 µg/m³], "Corr", [Corr Trips vs PM2.5])', workspace=WS))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# 4-page report RPT_UrbanAnalytics (PBIR format) bound to SM_UrbanAnalytics: Mobility, Air Quality, Mobility vs AQ, Economic Impact.
# Theme, report settings and the model connection are reused from the existing report, or on the very first run from a blank
# report TEMPLATE created once in the UI (open SM_UrbanAnalytics -> Create report -> save as RPT_Template_Blank).
RPT, TEMPLATE = "RPT_UrbanAnalytics", "RPT_Template_Blank"
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/report/definition"


def get_parts(name):
    rid = next((i["id"] for i in client.get(f"v1/workspaces/{ws_id}/reports").json()["value"] if i["displayName"] == name), None)
    if rid is None:
        return {}
    r = client.post(f"v1/workspaces/{ws_id}/reports/{rid}/getDefinition", json={})
    if r.status_code == 202:
        lro(r)
        r = client.get(r.headers["Location"].rstrip("/") + "/result")
    return {p["path"]: base64.b64decode(p["payload"]).decode("utf-8") for p in r.json()["definition"]["parts"]}


def field(t, f, m):
    return {"Measure" if m else "Column": {"Expression": {"SourceRef": {"Entity": t}}, "Property": f}}


def container(vid, x, y, w, h, visual):
    return vid, {"$schema": f"{SCHEMA}/visualContainer/2.0.0/schema.json", "name": vid, "position": {"x": x, "y": y, "z": 0, "height": h, "width": w}, "visual": visual}


def visual(vid, vtype, x, y, w, h, roles, title=None):
    qs = {role: {"projections": [{"field": field(t, f, m), "queryRef": f"{t}.{f}", "nativeQueryRef": f} for t, f, m in items]} for role, items in roles.items()}
    v = {"visualType": vtype, "query": {"queryState": qs}, "drillFilterOtherVisuals": True}
    if vtype == "slicer":
        v["objects"] = {"data": [{"properties": {"mode": {"expr": {"Literal": {"Value": "'Dropdown'"}}}}}]}
    if title:
        v["visualContainerObjects"] = {"title": [{"properties": {"show": {"expr": {"Literal": {"Value": "true"}}}, "text": {"expr": {"Literal": {"Value": "'" + title + "'"}}}}}]}
    return container(vid, x, y, w, h, v)


def title(vid, text):
    return container(vid, 20, 10, 860, 50, {"visualType": "textbox", "objects": {"general": [{"properties": {"paragraphs": [{"textRuns": [{"value": text, "textStyle": {"fontSize": "20pt", "fontWeight": "bold"}}]}]}}]}})


def cards(prefix, table, measures, y=70):
    w = (1240 - 20 * (len(measures) - 1)) // len(measures)
    return [visual(f"{prefix}c{i}", "card", 20 + i * (w + 20), y, w, 110, {"Values": [(table, m, True)]}) for i, m in enumerate(measures)]


T, A, MQ, E = "FactTaxiDaily", "FactAirQualityDaily", "MartMobilityAirQualityDaily", "MartRevenueFxMonthly"
p1 = [title("p1t", "Mobility - NYC yellow taxi demand"), visual("p1s1", "slicer", 900, 15, 170, 50, {"Values": [("DimDate", "year", False)]}), visual("p1s2", "slicer", 1090, 15, 170, 50, {"Values": [("DimZone", "borough", False)]})]
p1 += cards("p1", T, ["Trips", "Avg Trips per Day", "Revenue USD", "Avg Fare USD", "Avg Fare EUR"])
p1 += [visual("p1l", "lineChart", 20, 200, 820, 250, {"Category": [("DimDate", "month_start", False)], "Y": [(T, "Trips", True)]}, "Trips per month"), visual("p1b", "clusteredBarChart", 860, 200, 400, 250, {"Category": [("DimZone", "borough", False)], "Y": [(T, "Trips", True)]}, "Trips by pickup borough"), visual("p1tb", "tableEx", 20, 470, 1240, 230, {"Values": [("DimZone", "zone", False), ("DimZone", "borough", False), (T, "Trips", True), (T, "Revenue USD", True), (T, "Avg Fare USD", True), (T, "Avg Fare EUR", True), (T, "Avg Distance mi", True)]}, "Busiest pickup zones")]
p2 = [title("p2t", "Air quality - OpenAQ stations around NYC"), visual("p2s1", "slicer", 900, 15, 170, 50, {"Values": [("DimDate", "year", False)]}), visual("p2s2", "slicer", 1090, 15, 170, 50, {"Values": [("DimLocation", "borough", False)]})]
p2 += cards("p2", A, ["PM2.5 µg/m³", "NO2 ppb", "O3 ppb", "PM2.5 WHO Exceedance %", "Stations"])
p2 += [visual("p2l", "lineChart", 20, 200, 820, 250, {"Category": [("DimDate", "date", False)], "Y": [(A, "PM2.5 µg/m³", True), (A, "NO2 ppb", True), (A, "O3 ppb", True)]}, "Daily pollutant levels"), visual("p2b", "clusteredBarChart", 860, 200, 400, 250, {"Category": [("DimLocation", "borough", False)], "Y": [(A, "PM2.5 µg/m³", True), (A, "NO2 ppb", True)]}, "Pollution by borough"), visual("p2tb", "tableEx", 20, 470, 1240, 230, {"Values": [("DimLocation", "location_name", False), ("DimLocation", "borough", False), (A, "PM2.5 µg/m³", True), (A, "NO2 ppb", True), (A, "O3 ppb", True), (A, "PM2.5 WHO Exceedance %", True)]}, "Stations")]
p3 = [title("p3t", "Mobility vs air quality - daily, per borough"), visual("p3s1", "slicer", 900, 15, 170, 50, {"Values": [("DimDate", "year", False)]}), visual("p3s2", "slicer", 1090, 15, 170, 50, {"Values": [(MQ, "borough", False)]})]
p3 += cards("p3", MQ, ["Corr Trips vs PM2.5", "Corr Trips vs NO2", "MAQ PM2.5", "MAQ NO2", "Days with AQ data"])
p3 += [visual("p3c", "lineClusteredColumnComboChart", 20, 200, 820, 250, {"Category": [("DimDate", "date", False)], "Y": [(MQ, "MAQ Trips", True)], "Y2": [(MQ, "MAQ PM2.5", True)]}, "Daily trips (columns) vs PM2.5 (line)"), visual("p3sc", "scatterChart", 860, 200, 400, 250, {"Category": [("DimDate", "date", False)], "X": [(MQ, "MAQ Trips", True)], "Y": [(MQ, "MAQ PM2.5", True)]}, "Trips vs PM2.5 (one dot per day)"), visual("p3tb", "tableEx", 20, 470, 1240, 230, {"Values": [(MQ, "borough", False), (MQ, "MAQ Trips", True), (MQ, "MAQ PM2.5", True), (MQ, "MAQ NO2", True), (MQ, "MAQ Avg Temp °C", True), (MQ, "Corr Trips vs PM2.5", True), (MQ, "Corr Trips vs NO2", True)]}, "Demand-pollution link by borough")]
p4 = [title("p4t", "Economic impact - revenue USD vs EUR and FX effect"), visual("p4s1", "slicer", 1090, 15, 170, 50, {"Values": [(E, "year", False)]})]
p4 += cards("p4", E, ["Revenue per Trip USD", "Revenue per Trip EUR", "FX Effect EUR", "Avg USD per EUR", "Revenue ppm of GDP"])
p4 += [visual("p4l", "lineChart", 20, 200, 820, 250, {"Category": [(E, "year_month", False)], "Y": [(E, "Revenue per Trip USD", True), (E, "Revenue per Trip EUR", True)]}, "Average revenue per trip"), visual("p4b", "clusteredColumnChart", 860, 200, 400, 250, {"Category": [(E, "year_month", False)], "Y": [(E, "FX Effect EUR", True)]}, "FX effect on EUR revenue"), visual("p4tb", "tableEx", 20, 470, 1240, 230, {"Values": [(E, "year", False), (E, "Monthly Revenue USD", True), (E, "Revenue per Trip USD", True), (E, "Revenue per Trip EUR", True), (E, "Avg USD per EUR", True), (E, "FX Effect EUR", True), (E, "Revenue ppm of GDP", True)]}, "Yearly summary")]
PAGES = [("mobility", "Mobility", p1), ("air_quality", "Air Quality", p2), ("mobility_vs_aq", "Mobility vs AQ", p3), ("economic_impact", "Economic Impact", p4)]

base = get_parts(RPT)
if "definition/report.json" not in base:
    base = get_parts(TEMPLATE)
if "definition/report.json" not in base:
    raise RuntimeError(f"Create a blank report {TEMPLATE} from {SM} once in the UI (Create report -> Save) to seed the PBIR theme")
parts = {k: v for k, v in base.items() if k in ("definition.pbir", "definition/version.json", "definition/report.json") or k.startswith("StaticResources/")}
parts["definition/pages/pages.json"] = json.dumps({"$schema": f"{SCHEMA}/pagesMetadata/1.1.0/schema.json", "pageOrder": [p[0] for p in PAGES], "activePageName": PAGES[0][0]})
for pn, dn, vis in PAGES:
    parts[f"definition/pages/{pn}/page.json"] = json.dumps({"$schema": f"{SCHEMA}/page/2.1.0/schema.json", "name": pn, "displayName": dn, "displayOption": "FitToPage", "height": 720, "width": 1280})
    for vid, vj in vis:
        parts[f"definition/pages/{pn}/visuals/{vid}/visual.json"] = json.dumps(vj)
rpt_id = upsert("reports", RPT, parts)
print("report", RPT, rpt_id, len(parts), "parts")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
