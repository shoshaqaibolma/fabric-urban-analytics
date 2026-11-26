-- Dashboard "Economic impact": revenue USD vs EUR, FX effect and GDP context.
CREATE VIEW [rpt].[vw_EconomicImpactMonthly]
AS
SELECT
    r.[year_month], r.[year], r.[trip_count], r.[revenue_usd], r.[revenue_eur],
    r.[avg_revenue_per_trip_usd], r.[avg_revenue_per_trip_eur], r.[avg_usd_per_eur],
    r.[revenue_eur_at_constant_fx], r.[fx_effect_eur],
    r.[us_gdp_usd_latest_available], r.[annualised_revenue_ppm_of_gdp],
    g.[gdp_growth_pct] AS [us_gdp_growth_pct]
FROM [dw].[MartRevenueFxMonthly] AS r
LEFT JOIN [dw].[DimGDP] AS g ON g.[country_iso3] = 'USA' AND g.[year] = r.[year];
GO
