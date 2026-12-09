from pathlib import Path

SQL = {
    "hour_weekday": """
        WITH coverage AS (
            SELECT weekday, COUNT(DISTINCT pickup_date) AS active_dates
            FROM trips GROUP BY weekday
        ), hourly AS (
            SELECT weekday, pickup_hour, COUNT(*) AS trips,
                   COUNT(valid_fare_usd) AS fare_records,
                   AVG(valid_fare_usd) AS mean_fare_usd,
                   percentile_approx(valid_fare_usd, 0.5, 10000) AS median_fare_usd
            FROM trips GROUP BY weekday, pickup_hour
        )
        SELECT * FROM hourly JOIN coverage USING (weekday) ORDER BY weekday, pickup_hour
    """,
    "daily": """
        SELECT pickup_date, COUNT(*) AS trips, COUNT(valid_fare_usd) AS fare_records,
               AVG(valid_fare_usd) AS mean_fare_usd, SUM(valid_fare_usd) AS sum_fare_usd
        FROM trips GROUP BY pickup_date ORDER BY pickup_date
    """,
    "distance_fare": """
        WITH bands AS (
            SELECT CASE WHEN valid_distance_miles < 1 THEN 1
                        WHEN valid_distance_miles < 3 THEN 2
                        WHEN valid_distance_miles < 5 THEN 3
                        WHEN valid_distance_miles < 10 THEN 4
                        WHEN valid_distance_miles < 20 THEN 5 ELSE 6 END AS distance_band,
                   valid_fare_usd
            FROM trips WHERE valid_distance_miles IS NOT NULL AND valid_fare_usd IS NOT NULL
        )
        SELECT distance_band, COUNT(*) AS trips, AVG(valid_fare_usd) AS mean_fare_usd,
               percentile_approx(valid_fare_usd, 0.5, 10000) AS median_fare_usd
        FROM bands GROUP BY distance_band ORDER BY distance_band
    """,
    "distance_correlation": """
        SELECT COUNT(*) AS matched_rows, corr(valid_distance_miles, valid_fare_usd) AS pearson_r,
               COUNT_IF(valid_distance_miles >= 1 AND valid_distance_miles < 20) AS central_rows,
               corr(CASE WHEN valid_distance_miles >= 1 AND valid_distance_miles < 20
                         THEN valid_distance_miles END, valid_fare_usd) AS pearson_r_1_to_under_20
        FROM trips WHERE valid_distance_miles IS NOT NULL AND valid_fare_usd IS NOT NULL
    """,
    "duration": """
        WITH bands AS (
            SELECT CASE WHEN duration_min < 5 THEN 1 WHEN duration_min < 10 THEN 2
                        WHEN duration_min < 20 THEN 3 WHEN duration_min < 40 THEN 4
                        WHEN duration_min < 60 THEN 5 ELSE 6 END AS duration_band
            FROM trips
        )
        SELECT duration_band, COUNT(*) AS trips FROM bands
        GROUP BY duration_band ORDER BY duration_band
    """,
    "passengers": """
        SELECT passenger_count, COUNT(*) AS trips FROM trips
        GROUP BY passenger_count ORDER BY trips DESC, passenger_count
    """,
    "payments": """
        SELECT payment_type, payment_label, COUNT(*) AS trips,
               AVG(duration_min) AS mean_duration_min, AVG(valid_fare_usd) AS mean_fare_usd
        FROM trips GROUP BY payment_type, payment_label ORDER BY trips DESC, payment_type
    """,
}

for direction, location in (("pickup", "PULocationID"), ("dropoff", "DOLocationID")):
    SQL[f"{direction}_zones"] = f"""
        SELECT {location} AS location_id,
               COALESCE({direction}_borough, 'Unmatched lookup') AS borough,
               COALESCE({direction}_zone, 'Unmatched lookup') AS zone,
               COUNT(*) AS trips FROM trips
        GROUP BY {location}, {direction}_borough, {direction}_zone
        ORDER BY trips DESC, location_id
    """


def analyze(spark, processed: Path, output: Path):
    spark.read.parquet(processed.as_posix()).createOrReplaceTempView("trips")
    output.mkdir(parents=True, exist_ok=True)
    for name, query in SQL.items():
        spark.sql(query).toPandas().to_csv(output / f"{name}.csv", index=False)
