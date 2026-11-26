import numpy as np
import pandas as pd

from urban_analytics import analytics as A


def test_correlations_and_hourly_link():
    rng = np.random.default_rng(1)
    trips = rng.integers(10, 100, 200)
    df = pd.DataFrame({"borough": ["A"] * 100 + ["B"] * 100, "hour": list(range(10)) * 20, "taxi_trips": trips,
                       "pm25_ugm3": trips * 0.1 + rng.normal(0, 0.5, 200)})
    df["pm25_avg_ugm3"] = df["pm25_ugm3"]
    c = A.correlation_table(df, "taxi_trips", ["pm25_avg_ugm3"], by="borough")
    assert set(c["borough"]) == {"A", "B"} and (c["pearson"] > 0.9).all()
    h = A.hourly_link(df)
    assert len(h) == 20 and h["pearson"].iloc[0] >= h["pearson"].iloc[-1]
