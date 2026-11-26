"""Geo helpers used by silver hooks."""

from __future__ import annotations

import csv

EARTH_RADIUS_KM = 6371.0


def haversine_expr(lat1: str, lon1: str, lat2: str, lon2: str) -> str:
    """Spark SQL expression for the great-circle distance in km."""
    return (
        f"2 * {EARTH_RADIUS_KM} * asin(sqrt(pow(sin(radians({lat2} - {lat1}) / 2), 2) + "
        f"cos(radians({lat1})) * cos(radians({lat2})) * pow(sin(radians({lon2} - {lon1}) / 2), 2)))"
    )


def assign_nearest_borough(df, ctx, source, lat_col: str = "latitude", lon_col: str = "longitude"):
    """Add ``borough`` + ``borough_distance_km`` = nearest borough centroid (seed borough_centroids.csv).

    Monitoring stations do not carry a borough; nearest-centroid is a deliberately simple,
    documented approximation (a polygon lookup against the TLC zone shapefile is the upgrade path).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    with open(ctx.cfg.seed_path("borough_centroids.csv"), encoding="utf-8", newline="") as fh:
        centroids = [(r["borough"], float(r["latitude"]), float(r["longitude"])) for r in csv.DictReader(fh)]
    cdf = ctx.spark.createDataFrame(centroids, "c_borough string, c_lat double, c_lon double")
    key_cols = [c for c in df.columns]
    joined = df.crossJoin(F.broadcast(cdf)).withColumn(
        "borough_distance_km", F.expr(haversine_expr(lat_col, lon_col, "c_lat", "c_lon")))
    w = Window.partitionBy(*[F.col(c) for c in ("sensor_id", "measured_at_utc") if c in key_cols] or key_cols) \
        .orderBy(F.col("borough_distance_km").asc())
    return (joined.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
                  .withColumnRenamed("c_borough", "borough")
                  .drop("_rn", "c_lat", "c_lon"))
