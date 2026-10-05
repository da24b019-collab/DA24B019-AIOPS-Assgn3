"""
compare_results.py  -  checks that Spark and Ray produced the SAME result ("pipeline parity").

It reads both output folders in small batches (so even ~100M rows fit in memory) and compares:
  - total number of rows
  - sums of several columns (distance, fare, speed, ids, timestamps)
  - number of trips and average speed for every pickup hour (0-23)
  - a check that the (borough, zone) text values match

Usage:
  python compare_results.py output/spark_result output/ray_result
"""
import sys
from collections import Counter

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds

NUMERIC_COLUMNS = [
    "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
    "fare_amount", "total_amount", "duration_sec", "pickup_hour", "speed_mph",
]
TIME_COLUMNS = ["tpep_pickup_datetime", "tpep_dropoff_datetime"]


def summarize(folder):
    """Go through the parquet folder batch by batch and collect simple statistics."""
    dataset = ds.dataset(folder, format="parquet")
    rows = 0
    sums = Counter()
    per_hour = Counter()
    per_hour_speed = Counter()
    zone_counts = Counter()
    for batch in dataset.to_batches():
        df = batch.to_pandas()
        rows += len(df)
        for col in NUMERIC_COLUMNS:
            sums[col] += float(df[col].sum())
        for col in TIME_COLUMNS:
            # convert each timestamp to whole seconds since 1970 (works for any time unit)
            epoch = batch.column(col).cast(pa.timestamp("s")).cast(pa.int64()).to_pandas()
            sums[col] += float(epoch.sum())
        for hour, group in df.groupby("pickup_hour"):
            per_hour[int(hour)] += len(group)
            per_hour_speed[int(hour)] += float(group["speed_mph"].sum())
        for key, n in df.groupby(["pickup_borough", "pickup_zone"], dropna=False).size().items():
            zone_counts[key] += int(n)
    return rows, sums, per_hour, per_hour_speed, zone_counts


def close(a, b):
    return abs(a - b) <= 1e-9 * max(1.0, abs(a), abs(b))


def main():
    spark_dir, ray_dir = sys.argv[1], sys.argv[2]
    s_rows, s_sums, s_hour, s_hour_speed, s_zone = summarize(spark_dir)
    r_rows, r_sums, r_hour, r_hour_speed, r_zone = summarize(ray_dir)

    ok = True
    print(f"Row count     spark = {s_rows:,}   ray = {r_rows:,}   ->", "MATCH" if s_rows == r_rows else "DIFFERENT")
    ok &= s_rows == r_rows

    print("\nColumn sums:")
    for col in NUMERIC_COLUMNS + TIME_COLUMNS:
        same = close(s_sums[col], r_sums[col])
        ok &= same
        print(f"  {col:24s} spark = {s_sums[col]:<22.6f} ray = {r_sums[col]:<22.6f} {'MATCH' if same else 'DIFFERENT'}")

    print("\nPer pickup hour (trips, average speed mph):")
    for hour in range(24):
        s_n, r_n = s_hour[hour], r_hour[hour]
        s_avg = s_hour_speed[hour] / s_n if s_n else float("nan")
        r_avg = r_hour_speed[hour] / r_n if r_n else float("nan")
        same = s_n == r_n and (s_n == 0 or close(s_avg, r_avg))
        ok &= same
        print(f"  hour {hour:2d}: spark {s_n:>10,} {s_avg:8.4f} | ray {r_n:>10,} {r_avg:8.4f}  {'MATCH' if same else 'DIFFERENT'}")

    same_zones = s_zone == r_zone
    ok &= same_zones
    print("\nBorough/zone text values and counts:", "MATCH" if same_zones else "DIFFERENT")

    print("\nRESULT:", "PIPELINES MATCH" if ok else "PIPELINES DO NOT MATCH")


if __name__ == "__main__":
    main()
