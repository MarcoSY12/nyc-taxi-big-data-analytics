from datetime import datetime

from pyspark.sql import functions as F
from pyspark.sql import types as T

from .common import COLUMN_TYPES, PAYMENTS, save_json, source_files
from .source import ZONE_FILE, inventory, zone_rows


def etl(spark, raw, months, output, audit_path):
    if output.exists():
        raise FileExistsError(f"Output already exists: {output}. Choose a new --run name.")
    metadata = inventory(raw, months)
    zone_schema = "location_id INT, borough STRING, zone STRING, service_zone STRING"
    zones = spark.createDataFrame(zone_rows(raw / ZONE_FILE), schema=zone_schema)
    batches = []
    for month, path in enumerate(source_files(raw, months), 1):
        batch = spark.read.parquet(path.as_posix()).select(
            *[F.col(name).cast(dtype).alias(name) for name, dtype in COLUMN_TYPES.items()]
        )
        start = F.lit(datetime(2024, month, 1).isoformat()).cast(T.TimestampNTZType())
        end = F.add_months(start.cast("date"), 1).cast(T.TimestampNTZType())
        pickup = F.col("tpep_pickup_datetime")
        dropoff = F.col("tpep_dropoff_datetime")
        duration = F.expr("timestampdiff(MICROSECOND, tpep_pickup_datetime, tpep_dropoff_datetime) / 60000000.0")
        reason = (
            F.when(pickup.isNull() | dropoff.isNull(), "missing_timestamp")
            .when((pickup < start) | (pickup >= end), "pickup_outside_source_month")
            .when(duration <= 0, "nonpositive_duration")
            .otherwise("kept")
        )
        batches.append(batch.withColumns({
            "pickup_month": F.lit(month),
            "duration_min": duration.cast("double"),
            "disposition": reason,
        }))

    combined = batches[0]
    for batch in batches[1:]:
        combined = combined.unionByName(batch)

    counts = [row.asDict() for row in combined.groupBy("pickup_month", "disposition")
              .count().orderBy("pickup_month", "disposition").collect()]
    for month, source in enumerate(metadata["trip_files"], 1):
        if sum(row["count"] for row in counts if row["pickup_month"] == month) != source["rows"]:
            raise RuntimeError(f"Spark audit failed to reconcile {source['file']}")

    kept = combined.where(F.col("disposition") == "kept").drop("disposition")
    fare = F.col("fare_amount")
    distance = F.col("trip_distance")
    payment_labels = F.create_map(*[F.lit(item) for pair in PAYMENTS.items() for item in pair])
    enriched = kept.withColumns({
        "pickup_date": F.to_date("tpep_pickup_datetime"),
        "pickup_hour": F.hour("tpep_pickup_datetime"),
        "weekday": F.weekday("tpep_pickup_datetime"),
        "valid_fare_usd": F.when((fare >= 0) & (fare < float("inf")), fare),
        "valid_distance_miles": F.when((distance > 0) & (distance < float("inf")), distance),
        "payment_label": F.coalesce(F.element_at(payment_labels, F.col("payment_type")),
                                    F.lit("Missing or unmapped code")),
    })
    for prefix, key in (("pickup", "PULocationID"), ("dropoff", "DOLocationID")):
        lookup = zones.select(
            F.col("location_id").alias(key),
            F.col("borough").alias(f"{prefix}_borough"),
            F.col("zone").alias(f"{prefix}_zone"),
        )
        enriched = enriched.join(F.broadcast(lookup), key, "left")

    flags = enriched.agg(
        F.count("*").alias("kept"),
        F.count_if(F.col("pickup_zone").isNull()).alias("unmatched_pickup_zone"),
        F.count_if(F.col("dropoff_zone").isNull()).alias("unmatched_dropoff_zone"),
        F.count_if(F.col("valid_distance_miles").isNull()).alias("distance_excluded_from_metric"),
        F.count_if(F.col("valid_fare_usd").isNull()).alias("fare_excluded_from_metric"),
        F.count_if(F.col("duration_min") > 180).alias("duration_over_180_minutes"),
        F.count_if(F.col("passenger_count").isNull()).alias("missing_passengers"),
        F.count_if(F.col("passenger_count") == 0).alias("zero_passengers"),
    ).first().asDict()
    if flags["kept"] != sum(row["count"] for row in counts if row["disposition"] == "kept"):
        raise RuntimeError("A zone join changed the trip count.")
    if not flags["kept"]:
        raise ValueError("No eligible trips in this run.")
    output.parent.mkdir(parents=True, exist_ok=True)
    (enriched.repartition(8, "pickup_month", "pickup_date")
     .write.partitionBy("pickup_month").mode("errorifexists").parquet(output.as_posix()))
    written = spark.read.parquet(output.as_posix()).count()
    if written != flags["kept"]:
        raise RuntimeError("Parquet read-back count differs from the ETL audit.")
    save_json(audit_path, {"rows_by_disposition": counts, "flags": flags, "readback_rows": written})
