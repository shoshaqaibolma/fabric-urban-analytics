#!/usr/bin/env python
"""Generate deterministic, *format-faithful* synthetic API responses for local runs and CI.

The real APIs (TLC CloudFront, OpenAQ v3, World Bank v2, ECB SDMX, Open-Meteo archive) are not
needed to develop or test the platform: this script writes responses with the same shapes,
column names, types and quirks (schema drift between taxi files, ECB weekend gaps, OpenAQ
pagination & sentinel values, World Bank null for the latest year, ...) plus a realistic signal:

* taxi demand follows hour-of-week profiles and rises with rain / cold,
* PM2.5 / NO2 rise with traffic and fall with wind and rain (wash-out),
so the analytics (correlations, dashboards) show something meaningful.

Usage: python scripts/generate_fixtures.py [--out tests/fixtures/http] [--trips-per-month 40000]
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import io
import json
import math
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

START = dt.date(2025, 1, 1)
END = dt.date(2025, 3, 31)
BOROUGHS = {  # name: (lat, lon, temp offset °C, taxi demand share)
    "Manhattan": (40.7831, -73.9712, 0.6, 0.78),
    "Brooklyn": (40.6782, -73.9442, 0.3, 0.07),
    "Queens": (40.7282, -73.7949, 0.0, 0.11),
    "Bronx": (40.8448, -73.8648, -0.4, 0.03),
    "Staten Island": (40.5795, -74.1502, -0.6, 0.004),
}
MANHATTAN = [4, 12, 13, 24, 41, 42, 43, 45, 48, 50, 68, 74, 75, 79, 87, 88, 90, 100, 103, 107, 113, 114, 116,
             120, 125, 127, 128, 137, 140, 141, 142, 143, 144, 148, 151, 152, 153, 158, 161, 162, 163, 164, 166,
             170, 186, 194, 202, 209, 211, 224, 229, 230, 231, 232, 233, 234, 236, 237, 238, 239, 243, 244, 246,
             249, 261, 262, 263]
STATEN = [5, 6, 23, 44, 84, 99, 109, 110, 115, 118, 156, 172, 176, 187, 204, 206, 214, 221, 245, 251]
BRONX = [3, 18, 20, 31, 32, 46, 47, 51, 58, 59, 60, 69, 78, 81, 94, 119, 126, 136, 147, 159, 167, 168, 169, 174,
         182, 183, 184, 185, 199, 200, 208, 212, 213, 220, 235, 240, 241, 242, 247, 248, 250, 254, 259]
QUEENS = [2, 7, 8, 9, 10, 15, 16, 19, 27, 28, 30, 38, 53, 56, 57, 64, 70, 73, 82, 83, 92, 93, 95, 96, 98, 101,
          102, 117, 121, 122, 124, 129, 130, 131, 132, 134, 135, 138, 139, 145, 146, 157, 160, 171, 173, 175, 179,
          180, 191, 192, 193, 196, 197, 198, 201, 203, 205, 207, 215, 216, 218, 219, 223, 226, 252, 253, 258, 260]
KNOWN_ZONES = {1: "Newark Airport", 132: "JFK Airport", 138: "LaGuardia Airport", 161: "Midtown Center",
               162: "Midtown East", 186: "Penn Station/Madison Sq West", 230: "Times Sq/Theatre District",
               236: "Upper East Side North", 237: "Upper East Side South", 264: "N/A", 265: "Outside of NYC"}
HOURLY_PROFILE = np.array([0.45, 0.30, 0.20, 0.14, 0.13, 0.20, 0.45, 0.80, 1.00, 1.00, 0.95, 0.98,
                           1.02, 1.03, 1.08, 1.12, 1.15, 1.25, 1.35, 1.30, 1.15, 1.05, 0.95, 0.70])


def zone_table() -> list[dict]:
    rows = []
    for i in range(1, 266):
        if i == 1:
            b, sz = "EWR", "EWR"
        elif i == 264:
            b, sz = "Unknown", "N/A"
        elif i == 265:
            b, sz = "N/A", "N/A"
        elif i in MANHATTAN:
            b, sz = "Manhattan", "Yellow Zone" if i in (161, 162, 230, 186, 236, 237) else "Boro Zone"
        elif i in STATEN:
            b, sz = "Staten Island", "Boro Zone"
        elif i in BRONX:
            b, sz = "Bronx", "Boro Zone"
        elif i in QUEENS:
            b, sz = "Queens", "Airports" if i in (132, 138) else "Boro Zone"
        else:
            b, sz = "Brooklyn", "Boro Zone"
        rows.append({"LocationID": i, "Borough": b, "Zone": KNOWN_ZONES.get(i, f"{b} Zone {i}"), "service_zone": sz})
    return rows


def hours(start: dt.date, end: dt.date) -> list[dt.datetime]:
    t, out = dt.datetime.combine(start, dt.time()), []
    while t.date() <= end:
        out.append(t)
        t += dt.timedelta(hours=1)
    return out


# ------------------------------------------------------------------------------ weather
def make_weather(rng) -> dict[str, dict[str, list]]:
    ts = hours(START, END)
    n = len(ts)
    # shared synoptic signals (all boroughs see the same storms)
    doy = np.array([t.timetuple().tm_yday for t in ts])
    hod = np.array([t.hour for t in ts])
    seasonal = -0.5 + 7.5 * (doy - 15) / 75.0                    # ~0°C mid Jan -> ~7°C end Mar
    diurnal = -3.5 * np.cos(2 * np.pi * (hod - 3) / 24)
    synoptic = np.zeros(n)
    for i in range(1, n):
        synoptic[i] = 0.995 * synoptic[i - 1] + rng.normal(0, 0.35)
    wind = np.zeros(n)
    wind[0] = 15
    for i in range(1, n):
        wind[i] = max(0.5, 0.97 * wind[i - 1] + 0.03 * 15 + rng.normal(0, 1.6))
    precip = np.zeros(n)
    i = 0
    while i < n:  # storms: ~ every 4 days, 3-14 hours
        i += int(rng.exponential(90))
        dur = int(rng.integers(3, 15))
        if i < n:
            intensity = rng.gamma(2.0, 0.9)
            precip[i:i + dur] = np.clip(rng.gamma(1.5, intensity / 1.5, size=len(precip[i:i + dur])), 0, 25)
            wind[i:i + dur] += 8
        i += dur
    out = {}
    for b, (lat, lon, off, _) in BOROUGHS.items():
        temp = seasonal + diurnal + synoptic + off + rng.normal(0, 0.4, n)
        rh = np.clip(62 + 25 * (precip > 0) - 1.2 * diurnal + rng.normal(0, 6, n), 15, 100)
        code = np.where(precip >= 0.1, np.where(temp < 0.5, 73, np.where(precip > 4, 65, 61)),
                        np.where(rng.random(n) < 0.35, 3, np.where(rng.random(n) < 0.5, 1, 0)))
        out[b] = {
            "lat": lat, "lon": lon,
            "time": [t.strftime("%Y-%m-%dT%H:%M") for t in ts],
            "temperature_2m": np.round(temp, 1).tolist(),
            "relative_humidity_2m": np.round(rh).astype(int).tolist(),
            "dew_point_2m": np.round(temp - (100 - rh) / 5, 1).tolist(),
            "apparent_temperature": np.round(temp - 0.12 * wind, 1).tolist(),
            "precipitation": np.round(precip, 1).tolist(),
            "rain": np.round(np.where(temp >= 0.5, precip, 0), 1).tolist(),
            "snowfall": np.round(np.where(temp < 0.5, precip * 0.7, 0), 2).tolist(),
            "weather_code": code.astype(int).tolist(),
            "cloud_cover": np.clip(np.where(precip > 0, 95, 40) + rng.normal(0, 20, n), 0, 100).round().astype(int).tolist(),
            "wind_speed_10m": np.round(wind * (1.1 if b == "Staten Island" else 1.0), 1).tolist(),
            "wind_direction_10m": rng.integers(0, 360, n).tolist(),
            "wind_gusts_10m": np.round(wind * 1.8 + rng.normal(0, 2, n).clip(0), 1).tolist(),
            "surface_pressure": np.round(1015 - 0.4 * synoptic * 3 - precip + rng.normal(0, 1, n), 1).tolist(),
        }
    return out


def open_meteo_payload(w: dict) -> dict:
    keys = [k for k in w if k not in ("lat", "lon")]
    return {
        "latitude": round(w["lat"], 6), "longitude": round(w["lon"], 6), "generationtime_ms": 4.2,
        "utc_offset_seconds": -18000, "timezone": "America/New_York", "timezone_abbreviation": "GMT-5",
        "elevation": 21.0,
        "hourly_units": {k: ("iso8601" if k == "time" else "unit") for k in keys},
        "hourly": {k: w[k] for k in keys},
    }


# ------------------------------------------------------------------------------ taxi
def demand_multiplier(t: dt.datetime, w: dict, idx: int) -> float:
    profile = HOURLY_PROFILE[t.hour]
    if t.weekday() >= 5:  # weekends: late mornings, busier nights
        profile = HOURLY_PROFILE[(t.hour - 2) % 24] * (1.25 if t.hour in (0, 1, 2, 22, 23) else 0.85)
    rain = 1.0 + 0.04 * min(w["precipitation"][idx], 6)
    cold = 1.06 if w["temperature_2m"][idx] < 0 else 1.0
    return profile * rain * cold


def make_taxi_month(rng, year: int, month: int, n_trips: int, weather: dict, zones: list[dict],
                    drift: str) -> pa.Table:
    month_start = dt.date(year, month, 1)
    nxt = dt.date(year + (month == 12), month % 12 + 1, 1)
    ts = hours(month_start, nxt - dt.timedelta(days=1))
    base_idx = {t: i for i, t in enumerate(hours(START, END))}
    by_borough = {b: [z["LocationID"] for z in zones if z["Borough"] == b] for b in BOROUGHS}
    cells, weights = [], []
    for t in ts:
        for b, (_, _, _, share) in BOROUGHS.items():
            cells.append((t, b))
            weights.append(share * demand_multiplier(t, weather[b], base_idx[t]))
    weights = np.array(weights) / np.sum(weights)
    picks = rng.choice(len(cells), size=n_trips, p=weights)

    pickup, pu, do, dist, dur = [], [], [], [], []
    for k in picks:
        t, b = cells[k]
        pickup.append(t + dt.timedelta(seconds=int(rng.integers(0, 3600))))
        pu.append(int(rng.choice(by_borough[b])) if rng.random() > 0.04 else int(rng.choice([132, 138])))
        do.append(int(rng.integers(1, 264)))
        d = float(np.clip(rng.lognormal(0.75, 0.75), 0.1, 60))
        dist.append(round(d, 2))
        dur.append(max(1.0, d / max(rng.normal(11, 3), 3) * 60 + rng.normal(4, 2)))
    pickup = np.array(pickup, dtype="datetime64[us]")
    dropoff = pickup + np.array([int(x * 60e6) for x in dur], dtype="timedelta64[us]")
    dist = np.array(dist)
    fare = np.round(3.0 + 2.5 * dist + 0.35 * np.array(dur), 2)
    tip = np.round(np.where(rng.random(n_trips) < 0.7, fare * rng.uniform(0.1, 0.25, n_trips), 0), 2)
    tolls = np.where(rng.random(n_trips) < 0.05, 6.94, 0.0)
    airport = np.where(np.isin(pu, [132, 138]), 1.75, 0.0)
    cbd = np.where(rng.random(n_trips) < 0.55, 0.75, 0.0)
    total = np.round(fare + 1.0 + 0.5 + tip + tolls + 1.0 + 2.5 + airport + cbd, 2)
    passengers = rng.choice([1, 1, 1, 1, 2, 2, 3, 4, 5, 6], n_trips).astype(float)
    payment = rng.choice([1, 1, 1, 1, 2, 2, 3, 4], n_trips)

    # --- dirty data (handled by silver rules / quarantine) ---
    m = n_trips
    bad = rng.choice(m, size=int(m * 0.004), replace=False)
    fare[bad[: len(bad) // 2]] *= -1
    total[bad[: len(bad) // 2]] *= -1
    dist[bad[len(bad) // 2:]] = 0.0
    passengers[rng.choice(m, size=int(m * 0.02), replace=False)] = np.nan
    out_of_month = rng.choice(m, size=max(3, int(m * 0.0005)), replace=False)
    pickup[out_of_month] = np.datetime64(f"{year - 1}-12-31T23:30:00")
    neg_dur = rng.choice(m, size=max(3, int(m * 0.0005)), replace=False)
    dropoff[neg_dur] = pickup[neg_dur] - np.timedelta64(5, "m")
    pu = np.array(pu)
    pu[rng.choice(m, size=max(2, int(m * 0.0003)), replace=False)] = 999

    cols = {
        "VendorID": pa.array(rng.choice([1, 2, 6, 7], n_trips), pa.int32()),
        "tpep_pickup_datetime": pa.array(pickup, pa.timestamp("us")),
        "tpep_dropoff_datetime": pa.array(dropoff, pa.timestamp("us")),
        # schema drift: int64 in Jan/Feb, double in March (TLC has changed this type over the years)
        "passenger_count": (pa.array(passengers, pa.float64(), from_pandas=True) if drift == "double"
                            else pa.array([None if np.isnan(x) else int(x) for x in passengers], pa.int64())),
        "trip_distance": pa.array(dist, pa.float64()),
        "RatecodeID": pa.array(np.where(np.isin(pu, [132, 138]), 2, 1).astype(float), pa.float64()),
        "store_and_fwd_flag": pa.array(rng.choice(["N", "N", "N", "Y"], n_trips)),
        "PULocationID": pa.array(pu, pa.int32()),
        "DOLocationID": pa.array(do, pa.int32()),
        "payment_type": pa.array(payment, pa.int64()),
        "fare_amount": pa.array(fare), "extra": pa.array(np.full(m, 1.0)), "mta_tax": pa.array(np.full(m, 0.5)),
        "tip_amount": pa.array(tip), "tolls_amount": pa.array(tolls),
        "improvement_surcharge": pa.array(np.full(m, 1.0)), "total_amount": pa.array(total),
        "congestion_surcharge": pa.array(np.full(m, 2.5)),
        # schema drift: column renamed Airport_fee -> airport_fee
        ("Airport_fee" if drift == "jan" else "airport_fee"): pa.array(airport),
        "cbd_congestion_fee": pa.array(cbd),
    }
    table = pa.table(cols)
    dupes = table.take(pa.array(rng.choice(m, size=int(m * 0.002), replace=False)))  # exact duplicates
    return pa.concat_tables([table, dupes])


# ------------------------------------------------------------------------------ OpenAQ
def make_openaq(rng, weather, out: Path, index: list, zones) -> None:
    stations = [  # id, name, borough, lat, lon, parameters (+ an ignored CO sensor)
        (2043, "Manhattan - IS 45", "Manhattan", 40.7999, -73.9341, ["pm25", "no2", "o3"]),
        (2047, "Manhattan - PS 19 Broadway", "Manhattan", 40.7161, -73.9973, ["pm25", "no2"]),
        (3311, "Queens College", "Queens", 40.7369, -73.8215, ["pm25", "no2", "o3", "co"]),
        (3315, "Maspeth Library", "Queens", 40.7272, -73.8931, ["pm25"]),
        (4120, "Brooklyn - PS 274", "Brooklyn", 40.6953, -73.9276, ["pm25", "no2"]),
        (4122, "Brooklyn Queensborough CC", "Brooklyn", 40.6526, -73.9533, ["pm25"]),
        (5501, "Bronx - IS 52", "Bronx", 40.8162, -73.9020, ["pm25", "no2", "o3"]),
        (6601, "Port Richmond", "Staten Island", 40.6335, -74.1371, ["pm25", "o3"]),
    ]
    param_meta = {"pm25": (2, "µg/m³", "PM2.5"), "no2": (7, "ppm", "NO₂ ppm"), "o3": (10, "ppm", "O₃ ppm"),
                  "co": (8, "ppm", "CO ppm")}
    ts = hours(START, END)
    taxi_signal = {}
    for b, (_, _, _, _share) in BOROUGHS.items():
        taxi_signal[b] = np.array([demand_multiplier(t, weather[b], i) for i, t in enumerate(ts)])
    results, sensor_id = [], 100000
    sensors = []
    for sid, name, b, lat, lon, params in stations:
        loc_sensors = []
        for p in params:
            sensor_id += 1
            pid, units, disp = param_meta[p]
            loc_sensors.append({"id": sensor_id, "name": f"{p} {units}",
                                "parameter": {"id": pid, "name": p, "units": units, "displayName": disp}})
            sensors.append((sensor_id, p, units, b))
        results.append({
            "id": sid, "name": name, "locality": "New York-Northern New Jersey-Long Island", "timezone": "America/New_York",
            "country": {"id": 155, "code": "US", "name": "United States"}, "owner": {"id": 4, "name": "Unknown Governmental Organization"},
            "provider": {"id": 119, "name": "AirNow"}, "isMobile": False, "isMonitor": True, "instruments": [{"id": 2, "name": "Government Monitor"}],
            "sensors": loc_sensors, "coordinates": {"latitude": lat, "longitude": lon}, "licenses": None,
            "bounds": [lon, lat, lon, lat], "distance": None,
            "datetimeFirst": {"utc": "2016-03-06T19:00:00Z", "local": "2016-03-06T14:00:00-05:00"},
            "datetimeLast": {"utc": "2025-04-01T03:00:00Z", "local": "2025-03-31T23:00:00-04:00"},
        })
    f = "openaq/locations_p1.json"
    (out / f).parent.mkdir(parents=True, exist_ok=True)
    (out / f).write_text(json.dumps({"meta": {"name": "openaq-api", "website": "/", "page": 1, "limit": 1000,
                                               "found": len(results)}, "results": results}))
    index.append({"url": "https://api.openaq.org/v3/locations", "params": {"page": 1}, "file": f})

    for sid, p, units, b in sensors:
        w = weather[b]
        wind = np.array(w["wind_speed_10m"])
        rain = np.array(w["precipitation"])
        traffic = taxi_signal[b]
        if p == "pm25":
            val = 3 + 7.5 * traffic + 40 / (wind + 4) - 1.2 * np.minimum(rain, 4) + rng.normal(0, 1.5, len(ts))
        elif p == "no2":
            val = (5 + 18 * traffic + 120 / (wind + 5) + rng.normal(0, 2.5, len(ts))) / 1000  # ppm
        elif p == "o3":
            hod = np.array([t.hour for t in ts])
            val = (18 + 12 * np.sin(np.pi * (hod - 7) / 14).clip(0) - 6 * traffic + 0.4 * wind + rng.normal(0, 3, len(ts))) / 1000
        else:
            val = 0.3 + 0.2 * traffic + rng.normal(0, 0.05, len(ts))
        val = np.clip(val, 0, None)
        records = []
        for i, t in enumerate(ts):
            if rng.random() < 0.03:     # missing hours
                continue
            v = float(round(val[i], 4 if units == "ppm" else 1))
            if rng.random() < 0.002:    # sentinel values (rejected by silver rules)
                v = -999.0
            utc = t + dt.timedelta(hours=5 if t < dt.datetime(2025, 3, 9, 2) else 4)
            off = "-05:00" if t < dt.datetime(2025, 3, 9, 2) else "-04:00"
            records.append({
                "value": v, "flagInfo": {"hasFlags": False},
                "parameter": {"id": param_meta[p][0], "name": p, "units": units, "displayName": None},
                "period": {"label": "1hour", "interval": "01:00:00",
                           "datetimeFrom": {"utc": utc.strftime("%Y-%m-%dT%H:%M:%SZ"), "local": t.strftime("%Y-%m-%dT%H:%M:%S") + off},
                           "datetimeTo": {"utc": (utc + dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                                          "local": (t + dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S") + off}},
                "coordinates": None,
                "summary": {"min": v, "q02": v, "q25": v, "median": v, "q75": v, "q98": v, "max": v, "avg": v, "sd": None},
                "coverage": {"expectedCount": 1, "expectedInterval": "01:00:00", "observedCount": 1,
                             "observedInterval": "01:00:00", "percentComplete": 100.0, "percentCoverage": 100.0,
                             "datetimeFrom": None, "datetimeTo": None},
            })
        # fixtures ignore the datetime window (any chunk gets the full series; silver de-duplicates)
        for page in range(0, math.ceil(len(records) / 1000)):
            chunk = records[page * 1000:(page + 1) * 1000]
            f = f"openaq/sensor_{sid}_p{page + 1}.json"
            (out / f).write_text(json.dumps({"meta": {"name": "openaq-api", "website": "/", "page": page + 1,
                                                       "limit": 1000, "found": ">1000"}, "results": chunk}))
            index.append({"url": f"https://api.openaq.org/v3/sensors/{sid}/hours", "params": {"page": page + 1}, "file": f})


# ------------------------------------------------------------------------------ World Bank / ECB
def make_worldbank(rng, out: Path, index: list) -> None:
    countries = {"USA": ("US", "United States", 10.25e12, 36_300), "EMU": ("XC", "Euro area", 6.4e12, 19_800),
                 "GBR": ("GB", "United Kingdom", 1.66e12, 28_200), "JPN": ("JP", "Japan", 4.89e12, 38_500),
                 "CHN": ("CN", "China", 1.21e12, 959)}
    growth = {"USA": 0.042, "EMU": 0.03, "GBR": 0.035, "JPN": -0.003, "CHN": 0.115}
    for iso3, (iso2, name, gdp2000, pc2000) in countries.items():
        for ind, label in (("NY.GDP.MKTP.CD", "GDP (current US$)"), ("NY.GDP.PCAP.CD", "GDP per capita (current US$)")):
            base = gdp2000 if ind == "NY.GDP.MKTP.CD" else pc2000
            recs = []
            for year in range(2025, 1999, -1):  # API returns newest first
                val = base * (1 + growth[iso3]) ** (year - 2000) * (1 + rng.normal(0, 0.02))
                if year == 2020:
                    val *= 0.96
                recs.append({"indicator": {"id": ind, "value": label}, "country": {"id": iso2, "value": name},
                             "countryiso3code": iso3, "date": str(year),
                             "value": None if year == 2025 else round(val, 2 if ind.endswith("PCAP.CD") else 0),
                             "unit": "", "obs_status": "", "decimal": 0 if ind == "NY.GDP.MKTP.CD" else 1})
            payload = [{"page": 1, "pages": 1, "per_page": 1000, "total": len(recs), "sourceid": "2",
                        "sourcename": "World Development Indicators", "lastupdated": "2025-07-01"}, recs]
            f = f"worldbank/{iso3}_{ind}.json"
            (out / f).parent.mkdir(parents=True, exist_ok=True)
            (out / f).write_text(json.dumps(payload))
            index.append({"url": f"https://api.worldbank.org/v2/country/{iso3}/indicator/{ind}",
                          "params": {"format": "json", "page": 1}, "file": f})


def make_ecb(rng, out: Path, index: list) -> None:
    cols = ["KEY", "FREQ", "CURRENCY", "CURRENCY_DENOM", "EXR_TYPE", "EXR_SUFFIX", "TIME_PERIOD", "OBS_VALUE",
            "OBS_STATUS", "OBS_CONF", "OBS_PRE_BREAK", "OBS_COM", "TIME_FORMAT", "BREAKS", "COLLECTION",
            "COMPILING_ORG", "DISS_ORG", "DOM_SER_IDS", "PUBL_ECB", "PUBL_MU", "PUBL_PUBLIC", "UNIT_INDEX_BASE",
            "COMPILATION", "COVERAGE", "DECIMALS", "NAT_TITLE", "SOURCE_AGENCY", "SOURCE_PUB", "TITLE",
            "TITLE_COMPL", "UNIT", "UNIT_MULT"]
    buf = io.StringIO()
    wr = csv.writer(buf)
    wr.writerow(cols)
    d, rate = dt.date(2024, 11, 1), 1.085
    holidays = {dt.date(2024, 12, 25), dt.date(2024, 12, 26), dt.date(2025, 1, 1)}
    while d <= END:
        rate = max(1.0, rate + rng.normal(-0.0004, 0.004))
        if d.weekday() < 5 and d not in holidays:
            wr.writerow(["EXR.D.USD.EUR.SP00.A", "D", "USD", "EUR", "SP00", "A", d.isoformat(), f"{rate:.4f}", "A",
                         "F", "", "", "P1D", "", "A", "", "", "", "", "", "", "", "", "", "4", "", "4F0", "",
                         "US dollar/Euro", "ECB reference exchange rate, US dollar/Euro, 2:15 pm (C.E.T.)", "USD", "0"])
        d += dt.timedelta(days=1)
    f = "ecb/exr_usd_eur.csv"
    (out / f).parent.mkdir(parents=True, exist_ok=True)
    (out / f).write_text(buf.getvalue())
    index.append({"url_prefix": "https://data-api.ecb.europa.eu/service/data/EXR/D.USD.EUR.SP00.A", "file": f})


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(Path(__file__).resolve().parents[1] / "tests/fixtures/http"))
    ap.add_argument("--trips-per-month", type=int, default=40_000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(args.seed)
    index: list[dict] = []

    zones = zone_table()
    buf = io.StringIO()
    wr = csv.DictWriter(buf, fieldnames=list(zones[0]), quoting=csv.QUOTE_NONNUMERIC)
    wr.writeheader()
    wr.writerows(zones)
    (out / "tlc").mkdir(exist_ok=True)
    (out / "tlc/taxi_zone_lookup.csv").write_text(buf.getvalue())
    index.append({"url": "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv", "file": "tlc/taxi_zone_lookup.csv"})

    weather = make_weather(rng)
    for b, w in weather.items():
        f = f"open_meteo/{b.replace(' ', '_').lower()}.json"
        (out / f).parent.mkdir(parents=True, exist_ok=True)
        (out / f).write_text(json.dumps(open_meteo_payload(w)))
        index.append({"url": "https://archive-api.open-meteo.com/v1/archive",
                      "params": {"latitude": w["lat"], "longitude": w["lon"]}, "file": f})

    for month, drift in ((1, "jan"), (2, "int"), (3, "double")):
        table = make_taxi_month(rng, 2025, month, args.trips_per_month, weather, zones, drift)
        f = f"tlc/yellow_tripdata_2025-{month:02d}.parquet"
        pq.write_table(table, out / f)
        index.append({"url": f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-{month:02d}.parquet", "file": f})

    make_openaq(rng, weather, out, index, zones)
    make_worldbank(rng, out, index)
    make_ecb(rng, out, index)
    (out / "index.json").write_text(json.dumps(index, indent=1))
    print(f"wrote {len(index)} fixtures to {out}")


if __name__ == "__main__":
    main()
