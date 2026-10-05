"""
ray_clean.py  -  NYC Taxi data-cleaning pipeline using Ray Data (ray.data)

Pipeline (identical to spark_clean.py):
  1. Ingest    : read every monthly parquet file + the zone lookup CSV
  2. Cleanse   : drop null rows, drop duplicate rows, keep only valid trips
  3. Transform : join trips with zones, compute speed_mph with a Python function
  4. Export    : write the final table as Parquet

Timing is recorded for three stages:
  stage 1 = ingest + cleanse + join
  stage 2 = Python function only
  stage 3 = export
and for the total wall-clock time from start to finish.

Example (local test on 2 files):
  python ray_clean.py --trips-dir data/trips --zones data/taxi_zone_lookup.csv --max-files 2
Example (on the cluster):
  python ray_clean.py --address auto --trips-dir /shared/trips --zones /shared/taxi_zone_lookup.csv
"""
import argparse
import glob
import json
import os
import shutil
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import ray
from ray.data.expressions import col

# ---------------------------------------------------------------------------
# Settings that are the SAME in spark_clean.py and ray_clean.py
# ---------------------------------------------------------------------------
# The columns we keep, and the type every column must have.
# (Different monthly files store some columns with different types,
#  so we force one type for all files.)
SCHEMA = pa.schema([
    ("tpep_pickup_datetime", pa.timestamp("us")),
    ("tpep_dropoff_datetime", pa.timestamp("us")),
    ("passenger_count", pa.int32()),
    ("trip_distance", pa.float64()),
    ("PULocationID", pa.int32()),
    ("DOLocationID", pa.int32()),
    ("fare_amount", pa.float64()),
    ("total_amount", pa.float64()),
])
COLUMNS = SCHEMA.names


def calc_speed_mph(distance_miles, duration_sec):
    """The custom Python function. Speed of one trip in miles per hour.
    This exact same function is used in spark_clean.py."""
    if duration_sec is None or duration_sec <= 0:
        return None
    hours = duration_sec / 3600.0
    return round(distance_miles / hours, 2)


# ---------------------------------------------------------------------------
# Small functions that Ray applies to each batch of rows (a batch = a pyarrow Table)
# ---------------------------------------------------------------------------
def force_types(table):
    """Keep only our columns and force the agreed types (same as the .cast() in Spark)."""
    return table.select(COLUMNS).cast(SCHEMA, safe=False)


def drop_null_rows(table):
    """Remove rows that have a null (or NaN) in any column (same as Spark's dropna())."""
    keep = pa.array([True] * table.num_rows)
    for name in table.column_names:
        column = table[name]
        keep = pc.and_(keep, pc.is_valid(column))
        if pa.types.is_floating(column.type):
            is_nan = pc.fill_null(pc.is_nan(column), False)
            keep = pc.and_(keep, pc.invert(is_nan))
    return table.filter(keep)


def drop_duplicate_rows(table):
    """Keep one copy of every distinct row. Grouping a pyarrow table by ALL its columns
    gives one row per distinct combination. Ray only calls this on blocks where identical
    rows are guaranteed to sit together (see the repartition step in main())."""
    return table.group_by(COLUMNS).aggregate([]).select(COLUMNS)


def add_time_columns(table):
    """Format timestamps: add trip duration in seconds and the pickup hour (0-23)."""
    pickup = table["tpep_pickup_datetime"]
    dropoff = table["tpep_dropoff_datetime"]
    table = table.append_column("duration_sec", pc.seconds_between(pickup, dropoff))
    return table.append_column("pickup_hour", pc.hour(pickup).cast(pa.int32()))


def prepare_zones(table):
    """Keep only the zone columns we need, with the same names as in Spark."""
    return pa.table({
        "LocationID": table["LocationID"].cast(pa.int32()),
        "pickup_borough": table["Borough"],
        "pickup_zone": table["Zone"],
    })


def add_speed(table):
    """Apply the custom Python function to every row. Ray runs this as plain Python
    (no JVM, no data conversion between languages)."""
    distances = table["trip_distance"].to_pylist()
    durations = table["duration_sec"].to_pylist()
    speeds = [calc_speed_mph(d, s) for d, s in zip(distances, durations)]
    return table.append_column("speed_mph", pa.array(speeds, type=pa.float64()))


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------
def get_args():
    p = argparse.ArgumentParser()
    p.add_argument("--trips-dir", default="data/trips", help="folder with yellow_tripdata_*.parquet")
    p.add_argument("--zones", default="data/taxi_zone_lookup.csv", help="zone lookup CSV")
    p.add_argument("--output", default="output/ray_result", help="folder for the output parquet")
    p.add_argument("--results-json", default="results/ray_results.json", help="where to save timings")
    p.add_argument("--address", default=None, help="None = start local Ray, 'auto' = join the running cluster")
    p.add_argument("--max-files", type=int, default=0, help="use only the first N files (0 = all)")
    p.add_argument("--partitions", type=int, default=8, help="number of partitions for join / dedupe")
    p.add_argument("--show-counts", action="store_true",
                   help="print row count after each cleaning step (extra work, so don't use for benchmarks)")
    return p.parse_args()


def show_count(ds, label, enabled):
    """Optional debugging: print how many rows are left after a step.
    Ray is lazy and would re-run every earlier step for each count, so when counting
    we materialize (run once and keep the result) and return the materialized dataset."""
    if enabled:
        ds = ds.materialize()
        print(f"   [count] {label}: {ds.count():,}")
    return ds


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------
def main():
    args = get_args()
    total_start = time.perf_counter()
    ray.init(address=args.address, ignore_reinit_error=True)
    print("Ray resources:", ray.cluster_resources())

    # ---------------- STAGE 1: ingest + cleanse + join ----------------
    t0 = time.perf_counter()

    # 1. INGEST: read each parquet file separately, keep our columns, force the types,
    #    then stack all files together (union).
    files = sorted(glob.glob(os.path.join(args.trips_dir, "*.parquet")))
    if args.max_files > 0:
        files = files[: args.max_files]
    if not files:
        raise SystemExit(f"No parquet files found in {args.trips_dir}")
    print(f"Ray: reading {len(files)} parquet file(s)")
    per_file = [
        ray.data.read_parquet(f).select_columns(COLUMNS).map_batches(force_types, batch_format="pyarrow")
        for f in files
    ]
    trips = per_file[0].union(*per_file[1:]) if len(per_file) > 1 else per_file[0]
    trips = show_count(trips, "after ingest", args.show_counts)

    # 2. CLEANSE
    trips = trips.map_batches(drop_null_rows, batch_format="pyarrow")   # drop rows with nulls
    trips = show_count(trips, "after dropping nulls", args.show_counts)

    # Remove duplicates. Ray Data has no drop_duplicates(), so we do it in two steps:
    #   (a) repartition by ALL columns: identical rows are sent to the same block
    #   (b) inside each block, keep one copy of every distinct row (pyarrow group_by)
    # Because identical rows always end up in the same block, this removes all duplicates.
    trips = trips.repartition(num_blocks=args.partitions, shuffle=True, keys=COLUMNS)
    trips = trips.map_batches(drop_duplicate_rows, batch_size=None, batch_format="pyarrow")
    trips = show_count(trips, "after dropping duplicates", args.show_counts)

    # Format timestamps: add trip duration in seconds and the pickup hour (0-23)
    trips = trips.map_batches(add_time_columns, batch_format="pyarrow")

    # Keep only valid trips (positive distance and positive duration)
    trips = trips.filter(expr=(col("trip_distance") > 0) & (col("duration_sec") > 0))
    trips = show_count(trips, "after removing invalid trips", args.show_counts)

    # 3a. TRANSFORM - the join: attach pickup borough and zone name to each trip
    # null_values=[""] makes the CSV reader treat only empty cells as null (same as Spark),
    # so text such as "N/A" in the zone file stays as text.
    zones = ray.data.read_csv(
        args.zones,
        convert_options=pacsv.ConvertOptions(null_values=[""], strings_can_be_null=True),
    ).map_batches(prepare_zones, batch_format="pyarrow")
    joined = trips.join(
        zones,
        join_type="inner",
        num_partitions=args.partitions,
        on=("PULocationID",),
        right_on=("LocationID",),
    )
    # Keep exactly the columns we want (this also drops the extra zone key column, if any)
    joined = joined.select_columns(
        COLUMNS + ["duration_sec", "pickup_hour", "pickup_borough", "pickup_zone"]
    )

    # Force Ray to really run everything above (Ray is lazy) and keep the result in memory.
    joined = joined.materialize()
    rows_after_join = joined.count()
    stage1 = time.perf_counter() - t0
    print(f"Stage 1 (ingest + cleanse + join): {stage1:.2f} s   rows = {rows_after_join:,}")

    # ---------------- STAGE 2: Python function only ----------------
    t0 = time.perf_counter()
    final = joined.map_batches(add_speed, batch_format="pyarrow").materialize()
    final_rows = final.count()
    stage2 = time.perf_counter() - t0
    print(f"Stage 2 (Python function only): {stage2:.2f} s")

    # ---------------- STAGE 3: export ----------------
    t0 = time.perf_counter()
    shutil.rmtree(args.output, ignore_errors=True)   # start from an empty output folder
    final.write_parquet(args.output)
    stage3 = time.perf_counter() - t0
    print(f"Stage 3 (export to parquet): {stage3:.2f} s")

    total = time.perf_counter() - total_start
    print(f"TOTAL wall-clock time: {total:.2f} s   final rows = {final_rows:,}")

    # Save the numbers so we can build the report from REAL measurements
    os.makedirs(os.path.dirname(args.results_json) or ".", exist_ok=True)
    with open(args.results_json, "w") as f:
        json.dump(
            {
                "framework": "ray",
                "address": args.address,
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
    ray.shutdown()


if __name__ == "__main__":
    main()
