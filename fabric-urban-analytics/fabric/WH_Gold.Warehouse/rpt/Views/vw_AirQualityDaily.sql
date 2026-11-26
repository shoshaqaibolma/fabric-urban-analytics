-- Dashboard "Air quality": PM2.5 / NO2 / O3 trends by day and station.
CREATE VIEW [rpt].[vw_AirQualityDaily]
AS
SELECT
    a.[date], d.[year], d.[month_name], d.[season],
    a.[borough], l.[location_name], l.[latitude], l.[longitude],
    a.[parameter], a.[units], a.[avg_value], a.[min_value], a.[max_value], a.[p95_value],
    a.[measurement_hours], a.[who_guideline], a.[exceeds_who_guideline]
FROM [dw].[FactAirQualityDaily] AS a
JOIN [dw].[DimDate] AS d ON d.[date_key] = a.[date_key]
LEFT JOIN [dw].[DimLocation] AS l ON l.[location_id] = a.[location_id];
GO
