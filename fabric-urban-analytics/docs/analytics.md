# Analytics: key questions & dashboards

`NB_40_Analytics` answers the four key questions from the Gold marts with the tested helpers in
[`analytics.py`](../src/urban_analytics/analytics.py). The Warehouse exposes the same marts as
`rpt.*` views for Power BI (optional per the spec).

> The numbers and charts below come from a local run on the **synthetic fixtures** (Jan–Mar 2025).
> They demonstrate that the pipeline and the analysis work end to end. They are **not** findings about
> real NYC data: the fixture generator deliberately links pollution to traffic and wind so the
> analysis has a signal to detect. Run the pipeline against the live APIs for real results.

## Q1: How does traffic intensity relate to air quality?

Mart: `mart_mobility_air_quality_daily` (day × borough: trips, PM2.5, NO2, O3, weather).
`A.correlation_table(daily, "taxi_trips", ["pm25_avg_ugm3", "no2_avg_ppb"], by="borough")`.

![Taxi demand vs PM2.5](img/trips_vs_pm25.png)

At daily grain the link is weak (|r| ≤ 0.15) because weather (wind, rain) dominates day-to-day
variation. At hourly grain it is strong. That is why the hourly mart exists.

## Q2: Which zones / times show the strongest link?

Mart: `mart_weather_mobility_hourly`; `A.hourly_link(hourly)` gives correlation per borough × hour of day.

| borough | taxi_trips ~ NO2 (r) | taxi_trips ~ PM2.5 (r) |
|---|---|---|
| Manhattan | 0.83 | 0.76 |
| Queens | 0.71 | 0.66 |
| Brooklyn | 0.61 | 0.59 |
| Bronx | 0.47 | 0.43 |
| Staten Island | – | 0.17 |

![Hour-of-day profile](img/hour_profile.png)

The strongest borough × hour cells are late evening / night and the morning ramp-up (07–08) in
Manhattan and Queens.

## Q3: Average revenue per trip in USD vs EUR, and FX impact

Mart: `mart_revenue_fx_monthly`. `fx_effect_eur` = EUR revenue at the actual daily rate minus EUR
revenue at the period-average rate, which isolates the currency effect from volume and price.

| month | USD / trip | EUR / trip | avg USD per EUR | FX effect (EUR) |
|---|---|---|---|---|
| 2025-01 | 25.18 | 24.03 | 1.048 | −5,032 |
| 2025-02 | 25.30 | 24.20 | 1.045 | −2,752 |
| 2025-03 | 25.27 | 24.44 | 1.034 | +8,031 |

![Revenue USD vs EUR](img/revenue_usd_eur.png)

## Q4: Growth vs environmental quality over multiple years

`A.yearly_trend(daily, fx)` computes yearly trips, revenue, PM2.5/NO2 and US GDP with YoY change. GDP
comes from `dim_gdp`, falling back to the latest published year because the World Bank publishes with
a lag. The question needs several years of history: run `PL_Master_Daily` with `start_date=2019-01-01`
in PROD. With three synthetic months the trend table only has one row.

## Weather (extension)

![Demand by weather](img/weather_effect.png)

The demand index is trips relative to the typical value for the same borough, weekday and hour, so
rush-hour effects do not masquerade as weather effects. The interactive version of this analysis
is the Grafana dashboard ([integrations](integrations.md)).

## Power BI (optional)

Build a Direct Lake / Warehouse semantic model on `dw.*` with the relationships shown in
[architecture.md](architecture.md#star-schema). Suggested pages map to the spec's dashboards:

| Page | Source view | Visuals |
|---|---|---|
| Mobility | `rpt.vw_TaxiDaily` | trips/day line, avg fare card, top 10 pickup zones bar, airport share |
| Air quality | `rpt.vw_AirQualityDaily` | PM2.5/NO2 trend by station, WHO-exceedance days, map by lat/lon |
| Mobility vs air quality | `rpt.vw_MobilityAirQualityDaily` | dual-axis trips vs PM2.5, scatter with trend line per borough |
| Economic impact | `rpt.vw_EconomicImpactMonthly` | revenue USD vs EUR, FX effect waterfall, revenue ppm of GDP |

## Power BI semantic model & report (Phase 5)

`NB_60_Semantic_Model` builds both items with sempy and the Fabric REST API, so no extra packages are needed:

* **SM_UrbanAnalytics**: Direct Lake on `WH_Gold` with 10 `dw.*` tables plus hidden `sec.BoroughAccess`, 7 relationships
  to `DimDate` / `DimZone` / `DimLocation`, and 25 measures: trips, revenue USD/EUR, average fares, PM2.5/NO2/O3,
  WHO exceedance %, a Pearson correlation of trips vs PM2.5/NO2 per filter context, revenue per trip, FX effect,
  and revenue ppm of GDP.
* **RLS role `BoroughViewer`**: a dynamic filter that mirrors the warehouse policy `sec.BoroughFilter`. Users see the boroughs
  mapped to their UPN in `sec.BoroughAccess` (`'*'` = all). Members are assigned in the model's *Security* settings.
  Tables covered by the warehouse RLS policy fall back to DirectQuery under Direct Lake. This is expected.
* **RPT_UrbanAnalytics** (PBIR) has 4 pages: *Mobility*, *Air Quality*, *Mobility vs AQ* and *Economic Impact*. The theme is
  seeded once from a blank report `RPT_Template_Blank` created from the model in the UI.

First DEV build (26 Nov 2026): 157.5 M trips (Jan 2023 – Sep 2026), revenue €4.14 bn, average fare €18.32,
revenue per trip $29.26 / €26.31, average 1.1104 USD per EUR, cumulative FX effect −€7.0 M.

## Data coverage notes (DEV)

* **FX**: `DF_ECB_FX` only lands its rolling `DaysBack` window. History since Dec 2022 was backfilled once through the
  notebook connector (`force_notebook_engine=True`, `start_date=2022-12-01`). After that the daily window is enough.
* **Air quality**: `DF_OpenAQ` only lands the last `DaysBack` (3) days. History for 2023-01-01 – 2026-11-20 was
  backfilled once (26 Nov 2026) through the notebook connector (`force_notebook_engine=True`, 92-day windows, 16 windows,
  ~880k hourly rows). The API key was supplied only to the session, not stored. The warehouse now holds 37,904
  station-days from 58 stations, and 6,558 borough-days have both taxi trips and PM2.5 (Jan 2023 – Sep 2026).

### Findings: traffic intensity vs air quality (Q1/Q2)

Daily Pearson correlation of taxi trips (by pickup borough) with borough-average pollutant levels, 2023-01 – 2026-09:

| Borough | Days (PM2.5) | r trips vs PM2.5 | r trips vs NO2 | Avg PM2.5 µg/m³ | Avg NO2 ppb |
|---|---|---|---|---|---|
| Bronx | 1,310 | −0.02 | (no NO2 station) | 7.98 | (no NO2 station) |
| Brooklyn | 1,325 | 0.06 | (no NO2 station) | 9.48 | (no NO2 station) |
| Manhattan | 1,325 | −0.04 | 0.14 | 7.89 | 16.97 |
| Queens | 1,306 | −0.07 | (no NO2 station) | 9.46 | (no NO2 station) |
| Staten Island | 1,292 | 0.02 | −0.05 | 7.99 | 15.70 |

Day-to-day yellow-taxi volume explains essentially none of the variation in PM2.5 (|r| ≤ 0.07). PM2.5 is a
regional pollutant driven by weather and episodes such as the June 2023 Canadian wildfire smoke, which is visible as the spikes on
the *Mobility vs AQ* page. NO2, a traffic-related gas, shows a weak positive link in Manhattan only (r = 0.14), where taxi
demand is concentrated. Yellow taxis are a small share of total traffic, so this is a lower bound on the traffic effect,
not evidence that traffic does not matter.

* **SQL endpoint sync**: `NB_30_Build_Gold` ends by calling the `refreshMetadata` API for the LH_Gold SQL analytics
  endpoint, so `Load_Warehouse_Star_Schema` (daily and hourly pipelines) always sees new and changed Delta tables.
