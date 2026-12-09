import json
import subprocess
import sys
import time

import pandas as pd
import psutil
import pyarrow.parquet as pq

from .common import BENCH_COLUMNS, ROOT, save_json, source_files, spark_session
from .source import pandas_zones

TASKS = ("load", "filter", "group", "join")
GIB = 1024 ** 3


def guard_pandas(paths):
    rows = 0
    uncompressed = 0
    for path in paths:
        with pq.ParquetFile(path) as parquet:
            rows += parquet.metadata.num_rows
            for index in range(parquet.metadata.num_row_groups):
                group = parquet.metadata.row_group(index)
                for column_index in range(group.num_columns):
                    column = group.column(column_index)
                    if column.path_in_schema in BENCH_COLUMNS:
                        uncompressed += column.total_uncompressed_size
    estimate = max(rows * 192, uncompressed * 4)
    available = psutil.virtual_memory().available
    if estimate + 2 * GIB > available:
        raise MemoryError(f"Pandas skipped: estimated working allowance {estimate / GIB:.2f} GiB, "
                          f"{available / GIB:.2f} GiB available, 2 GiB reserved.")
    return rows


def pandas_workload(paths, zones, task):
    data = pd.concat([pd.read_parquet(path, columns=BENCH_COLUMNS) for path in paths],
                     ignore_index=True)
    if task == "load":
        return pd.DataFrame([{
            "trips": len(data), "id_sum": data.PULocationID.sum(),
            "distance_sum": data.trip_distance.sum(), "fare_sum": data.fare_amount.sum(),
        }])
    data = data.loc[data.trip_distance.ge(1) & data.trip_distance.lt(20)
                    & data.fare_amount.ge(0) & data.fare_amount.lt(500)
                    & data.PULocationID.notna()]
    if task == "filter":
        return pd.DataFrame([{"trips": len(data), "fare_sum": data.fare_amount.sum()}])
    key = "PULocationID"
    if task == "join":
        data = data.merge(zones, left_on="PULocationID", right_on="LocationID",
                          how="left", validate="many_to_one").assign(
                              zone=lambda frame: frame.Zone.fillna("<unmatched>"))
        key = "zone"
    return (data.groupby(key, sort=False).fare_amount.agg(trips="size", fare_sum="sum")
            .reset_index().rename(columns={key: "key"}))


def spark_workload(spark, paths, zones, task):
    from pyspark.sql import functions as F

    batches = [
        spark.read.parquet(path.as_posix()).select(
            F.col("PULocationID").cast("int").alias("PULocationID"),
            F.nanvl(F.col("trip_distance").cast("double"), F.lit(None)).alias("trip_distance"),
            F.nanvl(F.col("fare_amount").cast("double"), F.lit(None)).alias("fare_amount"))
        for path in paths
    ]
    data = batches[0]
    for batch in batches[1:]:
        data = data.unionByName(batch)
    if task == "load":
        return data.agg(F.count("*").alias("trips"),
                        F.coalesce(F.sum("PULocationID"), F.lit(0)).alias("id_sum"),
                        F.coalesce(F.sum("trip_distance"), F.lit(0)).alias("distance_sum"),
                        F.coalesce(F.sum("fare_amount"), F.lit(0)).alias("fare_sum")).toPandas()
    data = data.where((F.col("trip_distance") >= 1) & (F.col("trip_distance") < 20)
                      & (F.col("fare_amount") >= 0) & (F.col("fare_amount") < 500)
                      & F.col("PULocationID").isNotNull())
    if task == "filter":
        return data.agg(F.count("*").alias("trips"),
                        F.coalesce(F.sum("fare_amount"), F.lit(0)).alias("fare_sum")).toPandas()
    key = "PULocationID"
    if task == "join":
        data = data.join(F.broadcast(zones), "PULocationID", "left").withColumn(
            "zone", F.coalesce("zone", F.lit("<unmatched>")))
        key = "zone"
    return (data.groupBy(F.col(key).alias("key"))
            .agg(F.count("*").alias("trips"), F.sum("fare_amount").alias("fare_sum")).toPandas())


def canonical(frame):
    if "key" in frame:
        frame = frame.sort_values("key")
    return frame.reset_index(drop=True)


def assert_equivalent(left, right):
    left = canonical(left)
    right = canonical(right)
    integer_fields = [field for field in ("key", "trips", "id_sum") if field in left]
    pd.testing.assert_frame_equal(left[integer_fields], right[integer_fields],
                                  check_dtype=False, check_exact=True)
    pd.testing.assert_frame_equal(left.drop(columns=integer_fields),
                                  right.drop(columns=integer_fields),
                                  check_dtype=False, check_exact=False, rtol=1e-9, atol=1e-6)


def worker(engine, raw, months, repeats, output):
    paths = source_files(raw, months)
    zones = pandas_zones(raw)
    spark = None
    startup = None
    if engine == "pandas":
        guard_pandas(paths)
    else:
        start = time.perf_counter()
        spark = spark_session()
        startup = time.perf_counter() - start
        zones = spark.createDataFrame(list(zones[["LocationID", "Zone"]].itertuples(index=False, name=None)),
                                      "PULocationID INT, zone STRING")
    output.mkdir(parents=True, exist_ok=True)
    times = []
    try:
        for task in TASKS:
            for repeat in range(repeats):
                start = time.perf_counter()
                if spark is None:
                    result = pandas_workload(paths, zones, task)
                else:
                    result = spark_workload(spark, paths, zones, task)
                seconds = time.perf_counter() - start
                result.to_csv(output / f"{task}-{repeat + 1}.csv", index=False)
                times.append({"task": task, "repeat": repeat + 1, "seconds": seconds})
    finally:
        if spark is not None:
            spark.stop()
    save_json(output / "timings.json", {"startup_seconds": startup, "timings": times})


def benchmark(raw, sizes, repeats, output):
    output.mkdir(parents=True, exist_ok=True)
    summary = []
    for months in sizes:
        paths = source_files(raw, months)
        missing = [path.name for path in paths if not path.is_file()]
        if missing:
            summary.append({"months": months, "status": "Missing inputs", "missing_files": missing})
            continue
        try:
            rows = guard_pandas(paths)
        except MemoryError as error:
            summary.append({"months": months, "status": str(error)})
            continue
        entry = {"months": months, "rows": rows,
                 "compressed_trip_bytes": sum(path.stat().st_size for path in paths)}
        if not (raw / "taxi_zone_lookup.csv").is_file():
            summary.append({**entry, "status": "Missing official taxi_zone_lookup.csv."})
            continue
        completed = {}
        for engine in ("pandas", "spark"):
            target = output / f"{months:02d}-months" / engine
            args = [sys.executable, "-m", "taxi", "_bench-worker", "--raw", str(raw),
                    "--months", str(months), "--repeats", str(repeats),
                    "--engine", engine, "--output", str(target)]
            with subprocess.Popen(args, cwd=ROOT) as process:
                while process.poll() is None:
                    if engine == "pandas" and psutil.virtual_memory().available < 2 * GIB:
                        process.terminate()
                        entry[engine] = "Stopped: available RAM fell below 2 GiB."
                        break
                    time.sleep(0.2)
                code = process.wait()
            if code == 0:
                completed[engine] = target
            else:
                entry.setdefault(engine, f"Worker failed with exit code {code}.")
        if completed.keys() == {"pandas", "spark"}:
            try:
                for task in TASKS:
                    for repeat in range(1, repeats + 1):
                        name = f"{task}-{repeat}.csv"
                        assert_equivalent(pd.read_csv(completed["pandas"] / name),
                                          pd.read_csv(completed["spark"] / name))
            except AssertionError as error:
                entry["status"] = f"Output mismatch: {error}"
            else:
                timings = {}
                for engine, path in completed.items():
                    report = json.loads((path / "timings.json").read_text(encoding="utf-8"))
                    table = pd.DataFrame(report["timings"])
                    warm = table.loc[table.repeat > 1].groupby("task").seconds.median()
                    timings[engine] = {
                        "startup_seconds": report["startup_seconds"],
                        "first_pass_seconds": dict(zip(table.loc[table.repeat == 1].task,
                                                       table.loc[table.repeat == 1].seconds)),
                        "later_pass_median_seconds": warm.to_dict(),
                    }
                entry.update(status="Outputs matched", timings=timings)
        else:
            entry["status"] = "Comparison unavailable."
        summary.append(entry)
    save_json(output / "comparison.json", summary)
    return summary
