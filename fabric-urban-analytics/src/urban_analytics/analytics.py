"""Analytical helpers for NB_40_Analytics (pandas + matplotlib on Gold marts).

Kept in the package (not in the notebook) so the logic is unit-tested and reusable from Power BI
notebooks, the CLI or ad-hoc exploration.
"""

from __future__ import annotations

import pandas as pd


def correlation_table(df: pd.DataFrame, x: str, ys: list[str], by: str | None = None,
                      min_n: int = 10) -> pd.DataFrame:
    """Pearson and Spearman correlation of ``x`` with each ``y`` (optionally per group)."""
    groups = df.groupby(by) if by else [("all", df)]
    rows = []
    for key, g in groups:
        for y in ys:
            sub = g[[x, y]].dropna()
            if len(sub) < min_n or sub[x].nunique() < 2 or sub[y].nunique() < 2:
                continue
            rows.append({by or "group": key, "x": x, "y": y, "n": len(sub),
                         "pearson": round(sub[x].corr(sub[y]), 3),
                         "spearman": round(sub[x].corr(sub[y], method="spearman"), 3)})
    return pd.DataFrame(rows).sort_values("pearson", ascending=False, ignore_index=True) if rows else pd.DataFrame()


def hourly_link(hourly: pd.DataFrame, x: str = "taxi_trips", y: str = "pm25_ugm3") -> pd.DataFrame:
    """Correlation per borough x hour-of-day: where/when is the demand-pollution link strongest?"""
    out = []
    for (borough, hour), g in hourly.dropna(subset=[x, y]).groupby(["borough", "hour"]):
        if len(g) >= 10 and g[x].nunique() > 1:
            out.append({"borough": borough, "hour": hour, "n": len(g), "pearson": round(g[x].corr(g[y]), 3),
                        "avg_trips": round(g[x].mean(), 1), f"avg_{y}": round(g[y].mean(), 2)})
    res = pd.DataFrame(out)
    return res.sort_values("pearson", ascending=False, ignore_index=True) if len(res) else res


def weather_effect(hourly: pd.DataFrame) -> pd.DataFrame:
    """Average demand index by weather category and temperature band."""
    df = hourly.dropna(subset=["demand_index"])
    return (df.groupby(["weather_category", "temperature_band"])
              .agg(hours=("demand_index", "size"), demand_index=("demand_index", "mean"),
                   avg_trips=("taxi_trips", "mean"), avg_pm25=("pm25_ugm3", "mean"))
              .round(3).reset_index().sort_values("demand_index", ascending=False))


def yearly_trend(daily: pd.DataFrame, fx: pd.DataFrame) -> pd.DataFrame:
    """Q4: yearly mobility, revenue and pollution levels with YoY change."""
    d = daily.assign(year=pd.to_datetime(daily["date"]).dt.year)
    t = d.groupby("year").agg(taxi_trips=("taxi_trips", "sum"), pm25=("pm25_avg_ugm3", "mean"),
                              no2=("no2_avg_ppb", "mean"))
    r = fx.groupby("year").agg(revenue_usd=("revenue_usd", "sum"), us_gdp_usd=("us_gdp_usd_latest_available", "max"))
    out = t.join(r, how="left")
    for c in ("taxi_trips", "revenue_usd", "pm25", "no2", "us_gdp_usd"):
        out[f"{c}_yoy_pct"] = (out[c].pct_change(fill_method=None) * 100).round(2)
    return out.reset_index()


# ---------------------------------------------------------------------- plots
def _plt():
    import matplotlib.pyplot as plt

    return plt


def plot_trips_vs_pollution(daily: pd.DataFrame, borough: str = "Manhattan"):
    plt = _plt()
    d = daily[daily["borough"] == borough].sort_values("date")
    fig, ax = plt.subplots(figsize=(12, 4))
    ax.plot(pd.to_datetime(d["date"]), d["taxi_trips"], color="#2a6fdb", label="taxi trips / day")
    ax.set_ylabel("trips")
    ax2 = ax.twinx()
    ax2.plot(pd.to_datetime(d["date"]), d["pm25_avg_ugm3"], color="#d9480f", label="PM2.5 µg/m³")
    ax2.axhline(15, color="#d9480f", ls=":", lw=1, label="WHO 24h guideline")
    ax2.set_ylabel("PM2.5 µg/m³")
    ax.set_title(f"{borough}: taxi demand vs PM2.5")
    fig.legend(loc="upper right")
    fig.tight_layout()
    return fig


def plot_hour_of_day_profile(hourly: pd.DataFrame):
    plt = _plt()
    p = hourly.groupby("hour")[["taxi_trips", "pm25_ugm3", "no2_ppb"]].mean()
    fig, ax = plt.subplots(figsize=(10, 4))
    ax.bar(p.index, p["taxi_trips"], color="#2a6fdb", alpha=0.6, label="avg trips / hour")
    ax2 = ax.twinx()
    ax2.plot(p.index, p["pm25_ugm3"], color="#d9480f", marker="o", label="PM2.5")
    ax2.plot(p.index, p["no2_ppb"], color="#7048e8", marker="s", label="NO2 ppb")
    ax.set_xlabel("hour of day (NYC local)")
    ax.set_title("Hour-of-day profile: demand vs pollution")
    fig.legend(loc="upper left")
    fig.tight_layout()
    return fig


def plot_revenue_usd_eur(fx: pd.DataFrame):
    plt = _plt()
    f = fx.sort_values("year_month")
    fig, ax = plt.subplots(figsize=(10, 4))
    ax.plot(f["year_month"], f["avg_revenue_per_trip_usd"], marker="o", label="USD / trip")
    ax.plot(f["year_month"], f["avg_revenue_per_trip_eur"], marker="o", label="EUR / trip")
    ax2 = ax.twinx()
    ax2.bar(f["year_month"], f["fx_effect_eur"], alpha=0.25, color="grey", label="FX effect (EUR)")
    ticks = list(f["year_month"])[::max(1, len(f) // 12)]   # ~12 readable month labels
    ax.set_xticks(ticks)
    ax.set_xticklabels(ticks, rotation=45, ha="right")
    ax.set_title("Average revenue per trip: USD vs EUR")
    fig.legend(loc="upper left")
    fig.tight_layout()
    return fig


def plot_weather_effect(hourly: pd.DataFrame):
    plt = _plt()
    w = hourly.dropna(subset=["demand_index"]).groupby("weather_category")["demand_index"].mean().sort_values()
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.barh(w.index, w.values, color="#2a6fdb")
    ax.axvline(1.0, color="black", lw=1, ls=":")
    ax.set_xlabel("demand index (1.0 = typical for that hour of week)")
    ax.set_title("Taxi demand by weather category")
    fig.tight_layout()
    return fig
