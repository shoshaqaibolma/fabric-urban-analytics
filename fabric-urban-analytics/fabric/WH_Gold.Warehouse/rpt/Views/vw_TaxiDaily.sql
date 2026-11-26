-- Dashboard "Mobility": trips/day, average fare, busiest pickup zones (USD and EUR).
CREATE VIEW [rpt].[vw_TaxiDaily]
AS
SELECT
    f.[date], d.[year], d.[month_name], d.[day_name], d.[is_weekend],
    z.[borough], z.[zone], z.[service_zone], z.[is_airport],
    f.[trip_count], f.[passenger_count], f.[total_distance_mi], f.[avg_duration_min],
    f.[total_amount_usd], f.[total_amount_eur], f.[avg_fare_usd], f.[avg_fare_eur], f.[usd_per_eur]
FROM [dw].[FactTaxiDaily] AS f
JOIN [dw].[DimDate] AS d ON d.[date_key] = f.[date_key]
LEFT JOIN [dw].[DimZone] AS z ON z.[zone_key] = f.[pu_location_id];
GO
