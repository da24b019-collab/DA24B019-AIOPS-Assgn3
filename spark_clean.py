"""
spark_clean.py  -  NYC Taxi data-cleaning pipeline using Apache Spark (PySpark)

Pipeline (identical to ray_clean.py):
  1. Ingest    : read every monthly parquet file + the zone lookup CSV
  2. Cleanse   : drop null rows, drop duplicate rows, keep only valid trips
  3. Transform : join trips with zones, compute speed_mph with a Python UDF
  4. Export    : write the final table as Parquet

Timing is recorded for three stages:
  stage 1 = ingest + cleanse + join
  stage 2 = Python UDF only
  stage 3 = export
and for the total wall-clock time from start to finish.

Example (local test on 2 files):
  python spark_clean.py --trips-dir data/trips --zones data/taxi_zone_lookup.csv --max-files 2
Example (on the cluster):
  python spark_clean.py --master spark://<master-ip>:7077 --trips-dir /shared/trips --zones /shared/taxi_zone_lookup.csv
"""
import argparse
import glob
import json
import os
import sys
import time
from functools import reduce

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

# Spark runs the Python UDF in separate Python worker processes. Make them use the SAME
# Python (and packages) as this script. On a cluster, every worker machine must have this
# same Python path, or set PYSPARK_PYTHON yourself before running.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

# ---------------------------------------------------------------------------
# Settings that are the SAME in spark_clean.py and ray_clean.py
# ---------------------------------------------------------------------------
# The columns we keep, and the type every column must have.
# (Different monthly files store some columns with different types,
#  so we force one type for all files.)
COLUMN_TYPES = {
    "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp",
    "passenger_count": "int",
    "trip_distance": "double",
    "PULocationID": "int",
    "DOLocationID": "int",
    "fare_amount": "double",
    "total_amount": "double",
}


def calc_speed_mph(distance_miles, duration_sec):
    """The custom Python function (UDF). Speed of one trip in miles per hour.
    This exact same function is used in ray_clean.py."""
    if duration_sec is None or duration_sec <= 0:
        return None
    hours = duration_sec / 3600.0
    return round(distance_miles / hours, 2)


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------
def get_args():
    p = argparse.ArgumentParser()
    p.add_argument("--trips-dir", default="data/trips", help="folder with yellow_tripdata_*.parquet")
    p.add_argument("--zones", default="data/taxi_zone_lookup.csv", help="zone lookup CSV")
    p.add_argument("--output", default="output/spark_result", help="folder for the output parquet")
    p.add_argument("--results-json", default="results/spark_results.json", help="where to save timings")
    p.add_argument("--master", default="local[*]", help="local[*] or spark://<master-ip>:7077")
    p.add_argument("--max-files", type=int, default=0, help="use only the first N files (0 = all)")
    p.add_argument("--partitions", type=int, default=8, help="number of shuffle partitions")
    p.add_argument("--driver-memory", default="4g", help="Spark driver memory (reduce if you have little RAM)")
    p.add_argument("--executor-memory", default="4g", help="Spark executor memory (reduce if you have little RAM)")
    p.add_argument("--no-broadcast", action="store_true",
                   help="turn off Spark's automatic broadcast join, so the zone join is a full shuffle join (as in the class exercise)")
    p.add_argument("--show-counts", action="store_true",
                   help="print row count after each cleaning step (extra work, so don't use for benchmarks)")
    return p.parse_args()


def show_count(df, label, enabled):
    """Optional debugging: print how many rows are left after a step."""
    if enabled:
        print(f"   [count] {label}: {df.count():,}")


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------
def main():
    args = get_args()
    total_start = time.perf_counter()

    builder = (
        SparkSession.builder.appName("taxi_clean_spark")
        .master(args.master)
        .config("spark.sql.shuffle.partitions", args.partitions)
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.executor.memory", args.executor_memory)
        .config("spark.sql.session.timeZone", "UTC")                 # no time-zone shifting
        .config("spark.sql.parquet.inferTimestampNTZ.enabled", "false")
        .config("spark.sql.ansi.enabled", "false")                   # casts never crash, same as Ray
    )
    if args.no_broadcast:
        # -1 disables auto-broadcast, so Spark must shuffle BOTH sides of the join
        builder = builder.config("spark.sql.autoBroadcastJoinThreshold", -1)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    udf_speed = F.udf(calc_speed_mph, DoubleType())   # turn the Python function into a Spark UDF

    # ---------------- STAGE 1: ingest + cleanse + join ----------------
    t0 = time.perf_counter()

    # 1. INGEST: read each parquet file separately, keep our columns, force the types,
    #    then stack all files together (unionByName matches columns by name).
    files = sorted(glob.glob(os.path.join(args.trips_dir, "*.parquet")))
    if args.max_files > 0:
        files = files[: args.max_files]
    if not files:
        raise SystemExit(f"No parquet files found in {args.trips_dir}")
    print(f"Spark: reading {len(files)} parquet file(s)")
    per_file = [
        spark.read.parquet(f).select([F.col(c).cast(t).alias(c) for c, t in COLUMN_TYPES.items()])
        for f in files
    ]
    trips = reduce(DataFrame.unionByName, per_file)
    show_count(trips, "after ingest", args.show_counts)

    # 2. CLEANSE
    trips = trips.dropna()            # remove rows that have a null (or NaN) in any column
    show_count(trips, "after dropping nulls", args.show_counts)
    trips = trips.dropDuplicates()    # remove rows that are exact copies of another row
    show_count(trips, "after dropping duplicates", args.show_counts)

    # Format timestamps: add trip duration in seconds and the pickup hour (0-23)
    trips = trips.withColumn(
        "duration_sec",
        F.col("tpep_dropoff_datetime").cast("long") - F.col("tpep_pickup_datetime").cast("long"),
    ).withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))

    # Keep only valid trips (positive distance and positive duration)
    trips = trips.filter((F.col("trip_distance") > 0) & (F.col("duration_sec") > 0))
    show_count(trips, "after removing invalid trips", args.show_counts)

    # 3a. TRANSFORM - the join: attach pickup borough and zone name to each trip
    zones = (
        spark.read.option("header", True).csv(args.zones)
        .select(
            F.col("LocationID").cast("int").alias("LocationID"),
            F.col("Borough").alias("pickup_borough"),
            F.col("Zone").alias("pickup_zone"),
        )
    )
    joined = trips.join(zones, trips["PULocationID"] == zones["LocationID"], "inner").drop("LocationID")

    # Force Spark to really run everything above (Spark is lazy) and keep the result in memory.
    joined = joined.persist(StorageLevel.MEMORY_AND_DISK)
    rows_after_join = joined.count()
    stage1 = time.perf_counter() - t0
    print(f"Stage 1 (ingest + cleanse + join): {stage1:.2f} s   rows = {rows_after_join:,}")

    # ---------------- STAGE 2: Python UDF only ----------------
    t0 = time.perf_counter()
    final = joined.withColumn("speed_mph", udf_speed(F.col("trip_distance"), F.col("duration_sec")))
    final = final.persist(StorageLevel.MEMORY_AND_DISK)
    final_rows = final.count()        # runs the UDF on every row
    stage2 = time.perf_counter() - t0
    print(f"Stage 2 (Python UDF only): {stage2:.2f} s")

    # ---------------- STAGE 3: export ----------------
    t0 = time.perf_counter()
    final.write.mode("overwrite").parquet(args.output)
    stage3 = time.perf_counter() - t0
    print(f"Stage 3 (export to parquet): {stage3:.2f} s")

    total = time.perf_counter() - total_start
    print(f"TOTAL wall-clock time: {total:.2f} s   final rows = {final_rows:,}")

    # Save the numbers so we can build the report from REAL measurements
    os.makedirs(os.path.dirname(args.results_json) or ".", exist_ok=True)
    with open(args.results_json, "w") as f:
        json.dump(
            {
                "framework": "spark",
                "master": args.master,
                "no_broadcast": args.no_broadcast,
                "files": len(files),
                "final_rows": final_rows,
                "stage1_ingest_clean_join_sec": round(stage1, 2),
                "stage2_udf_sec": round(stage2, 2),
                "stage3_export_sec": round(stage3, 2),
                "total_sec": round(total, 2),
            },
            f,
            indent=2,
        )
    print(f"Timings saved to {args.results_json}")
    spark.stop()


if __name__ == "__main__":
    main()
