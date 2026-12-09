from pathlib import Path
import json
import os
import sys

ROOT = Path(__file__).resolve().parents[1]
CDN = "https://d37ci6vzurychx.cloudfront.net"
COLUMN_TYPES = {
    "tpep_pickup_datetime": "timestamp_ntz",
    "tpep_dropoff_datetime": "timestamp_ntz",
    "PULocationID": "int",
    "DOLocationID": "int",
    "passenger_count": "double",
    "payment_type": "int",
    "trip_distance": "double",
    "fare_amount": "double",
    "total_amount": "double",
}
BENCH_COLUMNS = ["PULocationID", "trip_distance", "fare_amount"]
PAYMENTS = {
    0: "Flex fare", 1: "Credit card", 2: "Cash", 3: "No charge",
    4: "Dispute", 5: "Unknown", 6: "Voided",
}


def source_files(raw, months):
    return [raw / f"yellow_tripdata_2024-{month:02d}.parquet"
            for month in range(1, months + 1)]


def save_json(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    staging = path.with_suffix(path.suffix + ".part")
    staging.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    staging.replace(path)


def spark_session():
    from pyspark.sql import SparkSession

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spill = ROOT / ".spark"
    spill.mkdir(exist_ok=True)
    return (
        SparkSession.builder.appName("NYC Yellow Taxi 2024")
        .master("local[4]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.local.dir", str(spill))
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
