"""Incremental copy of ``LH_Gold.mart_weather_mobility_hourly`` into TimescaleDB.

Each run:
1. ensures the schema (hypertable, continuous aggregate, compression policy) exists,
2. reads the high-water mark ``max(time)`` from TimescaleDB,
3. reads gold rows with ``observed_at >= watermark - overlap`` (re-syncs a configurable overlap so
   late-arriving taxi / air-quality data updates already synced hours),
4. converts NYC wall-clock timestamps to ``timestamptz`` and upserts via COPY + ON CONFLICT,
5. records the run in ``sync_runs`` (shown on the Grafana dashboard).
"""

from __future__ import annotations

import datetime as dt
import io
import logging
import os
from dataclasses import dataclass, field
from pathlib import Path

log = logging.getLogger(__name__)
HERE = Path(__file__).parent

COLUMNS = [
    "time", "borough", "hour", "day_of_week", "temperature_c", "apparent_temperature_c", "relative_humidity_pct",
    "precipitation_mm", "precipitation_3h_mm", "snowfall_cm", "wind_speed_kmh", "wind_gusts_kmh", "cloud_cover_pct",
    "surface_pressure_hpa", "weather_code", "weather_category", "temperature_band", "is_precipitating",
    "temp_change_24h_c", "taxi_trips", "taxi_revenue_usd", "avg_fare_usd", "avg_trip_duration_min", "demand_index",
    "pm25_ugm3", "no2_ppb", "o3_ppb",
]
INT_COLUMNS = {"hour", "day_of_week", "weather_code", "taxi_trips"}


@dataclass
class SyncSettings:
    dsn: str = field(default_factory=lambda: os.environ.get(
        "TSDB_DSN", "postgresql://postgres:postgres@localhost:5432/urban"))
    env: str | None = field(default_factory=lambda: os.environ.get("UA_ENV"))
    source_table: str = field(default_factory=lambda: os.environ.get("SYNC_SOURCE_TABLE", "mart_weather_mobility_hourly"))
    overlap_hours: int = field(default_factory=lambda: int(os.environ.get("SYNC_OVERLAP_HOURS", "72")))
    local_timezone: str = field(default_factory=lambda: os.environ.get("SYNC_LOCAL_TZ", "America/New_York"))
    full_resync: bool = field(default_factory=lambda: os.environ.get("SYNC_FULL", "false").lower() == "true")


@dataclass
class SyncResult:
    status: str
    rows_read: int = 0
    rows_upserted: int = 0
    watermark: dt.datetime | None = None
    message: str = ""


def ensure_schema(conn) -> bool:
    """Create tables; returns True when TimescaleDB features are active."""
    with conn.cursor() as cur:
        timescale = False
        try:
            cur.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
            timescale = True
        except Exception as exc:  # plain PostgreSQL (e.g. tests) - degrade gracefully
            conn.rollback()
            log.warning("TimescaleDB extension unavailable (%s) - using plain PostgreSQL tables", exc.__class__.__name__)
        cur.execute((HERE / "schema.sql").read_text())
        if timescale:
            cur.execute("SELECT EXISTS (SELECT 1 FROM timescaledb_information.continuous_aggregates "
                        "WHERE view_name = 'weather_mobility_daily')")
            already = cur.fetchone()[0]
            if not already:
                conn.commit()
                conn.autocommit = True  # continuous aggregates cannot be created inside a transaction
                try:
                    for stmt in _statements((HERE / "timescale.sql").read_text()):
                        cur.execute(stmt)
                finally:
                    conn.autocommit = False
        else:
            cur.execute((HERE / "postgres_fallback.sql").read_text())
    conn.commit()
    return timescale


def _statements(sql: str) -> list[str]:
    body = "\n".join(line for line in sql.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in body.split(";") if s.strip()]


def current_watermark(conn) -> dt.datetime | None:
    with conn.cursor() as cur:
        cur.execute("SELECT max(time) FROM weather_mobility_hourly")
        return cur.fetchone()[0]


def to_rows(df, local_tz: str):
    """Gold timestamps are NYC wall-clock values stored in a UTC Spark session -> real instants."""
    import pandas as pd

    ts = pd.to_datetime(df["observed_at"])
    if ts.dt.tz is not None:
        ts = ts.dt.tz_convert("UTC").dt.tz_localize(None)
    df = df.assign(time=ts.dt.tz_localize(local_tz, ambiguous=True, nonexistent="shift_forward"))
    df = df.dropna(subset=["time"]).drop_duplicates(subset=["time", "borough"], keep="last")
    for c in COLUMNS:
        if c not in df.columns:
            df[c] = None
    return df[COLUMNS]


def upsert(conn, df) -> int:
    if df.empty:
        return 0
    buf = io.StringIO()
    out = df.copy()
    for c in INT_COLUMNS:
        out[c] = out[c].astype("Int64")
    out["time"] = out["time"].map(lambda t: t.isoformat())
    out.to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    cols = ", ".join(COLUMNS)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in COLUMNS if c not in ("time", "borough"))
    with conn.cursor() as cur:
        cur.execute("CREATE TEMP TABLE _stage (LIKE weather_mobility_hourly INCLUDING DEFAULTS) ON COMMIT DROP")
        with cur.copy(f"COPY _stage ({cols}) FROM STDIN WITH (FORMAT csv, NULL '\\N')") as cp:
            cp.write(buf.getvalue())
        cur.execute(f"INSERT INTO weather_mobility_hourly ({cols}) SELECT {cols} FROM _stage "
                    f"ON CONFLICT (time, borough) DO UPDATE SET {updates}, synced_at = now()")
        n = cur.rowcount
    conn.commit()
    return n


def read_source(settings: SyncSettings, since: dt.datetime | None):
    from zoneinfo import ZoneInfo

    import pyarrow as pa
    import pyarrow.dataset as pads

    from ..lake_reader import LakeReader

    reader = LakeReader(settings.env)
    flt = None
    if since is not None:
        # watermark (instant) -> NYC wall clock, expressed the way it is stored in the Delta table
        wall = since.astimezone(ZoneInfo(settings.local_timezone)).replace(tzinfo=None)
        wall -= dt.timedelta(hours=settings.overlap_hours)
        field_type = reader.dataset("gold", settings.source_table).schema.field("observed_at").type
        tz = getattr(field_type, "tz", None)
        flt = pads.field("observed_at") >= pa.scalar(wall.replace(tzinfo=dt.timezone.utc) if tz else wall, type=field_type)
    return reader.read("gold", settings.source_table, filter_expr=flt)


def run_once(settings: SyncSettings | None = None) -> SyncResult:
    import psycopg

    settings = settings or SyncSettings()
    started = dt.datetime.now(dt.timezone.utc)
    with psycopg.connect(settings.dsn) as conn:
        ensure_schema(conn)
        wm = None if settings.full_resync else current_watermark(conn)
        try:
            df = read_source(settings, wm)
            rows = to_rows(df, settings.local_timezone)
            n = upsert(conn, rows)
            new_wm = current_watermark(conn)
            res = SyncResult("success", len(df), n, new_wm, f"since={wm.isoformat() if wm else 'beginning'}")
        except Exception as exc:
            conn.rollback()
            log.exception("weather sync failed")
            res = SyncResult("failed", message=repr(exc)[:2000])
        with conn.cursor() as cur:
            cur.execute("INSERT INTO sync_runs (job, started_at, finished_at, status, rows_read, rows_upserted, "
                        "watermark, message) VALUES (%s, %s, now(), %s, %s, %s, %s, %s)",
                        ("weather_sync", started, res.status, res.rows_read, res.rows_upserted, res.watermark,
                         res.message))
        conn.commit()
    log.info("weather sync %s: read=%s upserted=%s watermark=%s", res.status, res.rows_read, res.rows_upserted,
             res.watermark)
    if res.status != "success":
        raise RuntimeError(res.message)
    return res
