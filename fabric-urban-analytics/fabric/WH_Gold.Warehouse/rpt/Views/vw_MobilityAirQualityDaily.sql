-- Dashboard "Mobility vs Air Quality": daily demand, pollution and weather per borough.
CREATE VIEW [rpt].[vw_MobilityAirQualityDaily]
AS
SELECT
    m.[date], d.[year], d.[month_name], d.[day_name], d.[is_weekend], d.[season],
    m.[borough], m.[taxi_trips], m.[taxi_revenue_usd],
    m.[pm25_avg_ugm3], m.[pm25_max_ugm3], m.[no2_avg_ppb], m.[o3_avg_ppb], m.[pm25_exceeds_who],
    m.[avg_temperature_c], m.[total_precipitation_mm], m.[avg_wind_speed_kmh], m.[dominant_weather_category]
FROM [dw].[MartMobilityAirQualityDaily] AS m
JOIN [dw].[DimDate] AS d ON d.[date_key] = m.[date_key];
GO
