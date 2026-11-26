-- Calendar dimension. Range comes from environment vars date_dim_start / date_dim_end.
WITH d AS (
  SELECT explode(sequence(to_date('{{ var.date_dim_start }}'), to_date('{{ var.date_dim_end }}'), INTERVAL 1 DAY)) AS date
)
SELECT
  CAST(date_format(date, 'yyyyMMdd') AS INT)  AS date_key,
  date,
  year(date)                                  AS year,
  quarter(date)                               AS quarter,
  month(date)                                 AS month,
  date_format(date, 'MMMM')                   AS month_name,
  date_format(date, 'yyyy-MM')                AS year_month,
  trunc(date, 'MM')                           AS month_start,
  dayofmonth(date)                            AS day_of_month,
  ((dayofweek(date) + 5) % 7) + 1             AS day_of_week,      -- ISO: Monday = 1
  date_format(date, 'EEEE')                   AS day_name,
  weekofyear(date)                            AS iso_week,
  dayofweek(date) IN (1, 7)                   AS is_weekend,
  CASE WHEN month(date) IN (12, 1, 2) THEN 'Winter' WHEN month(date) IN (3, 4, 5) THEN 'Spring'
       WHEN month(date) IN (6, 7, 8) THEN 'Summer' ELSE 'Autumn' END AS season
FROM d
