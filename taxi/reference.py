"""Independent January check using one official Parquet file and Pandas."""

import sys
from pathlib import Path

import pandas as pd

from .common import COLUMN_TYPES, PAYMENTS, ROOT, save_json, source_files
from .plots import plot
from .profile import rules_pandas
from .source import ZONE_FILE, pandas_zones


def reference(raw, output):
    frame = pd.read_parquet(source_files(raw, 1)[0], columns=list(COLUMN_TYPES))
    duration, rules = rules_pandas(frame, 1)
    excluded = pd.concat(rules.values(), axis=1).any(axis=1)
    trips = frame.loc[~excluded].copy()
    del frame
    pickup = trips.tpep_pickup_datetime.dt
    trips["pickup_date"] = pickup.normalize()
    trips["weekday"] = pickup.weekday
    trips["pickup_hour"] = pickup.hour
    trips["duration_min"] = duration
    trips["fare"] = trips.fare_amount.where(trips.fare_amount.ge(0) & trips.fare_amount.lt(float("inf")))
    trips["distance"] = trips.trip_distance.where(
        trips.trip_distance.gt(0) & trips.trip_distance.lt(float("inf")))
    grouped = trips.groupby(["weekday", "pickup_hour"])
    tables = {
        "hour_weekday": grouped.agg(trips=("fare", "size"), fare_records=("fare", "count"),
                                    mean_fare_usd=("fare", "mean"), median_fare_usd=("fare", "median"))
        .reset_index()
        .merge(trips.groupby("weekday").pickup_date.nunique().rename("active_dates"), on="weekday"),
        "daily": trips.groupby("pickup_date").fare.agg(
            trips="size", fare_records="count", mean_fare_usd="mean", sum_fare_usd="sum").reset_index(),
        "passengers": trips.passenger_count.value_counts(dropna=False)
        .rename_axis("passenger_count").rename("trips").reset_index(),
    }
    tables["payments"] = trips.groupby("payment_type", dropna=False).agg(
        trips=("fare", "size"), mean_duration_min=("duration_min", "mean"),
        mean_fare_usd=("fare", "mean")).sort_values("trips", ascending=False).reset_index()
    tables["payments"]["payment_label"] = tables["payments"].payment_type.map(PAYMENTS).fillna(
        "Missing or unmapped code")
    distance_trips = trips.loc[trips.distance.notna() & trips.fare.notna(), ["distance", "fare"]]
    bands = pd.cut(distance_trips.distance, [0, 1, 3, 5, 10, 20, float("inf")],
                   right=False, labels=range(1, 7)).rename("distance_band")
    tables["distance_fare"] = distance_trips.groupby(bands, observed=True).fare.agg(
        trips="size", mean_fare_usd="mean", median_fare_usd="median").reset_index()
    duration_bands = pd.cut(trips.duration_min, [0, 5, 10, 20, 40, 60, float("inf")],
                            right=False, labels=range(1, 7))
    tables["duration"] = duration_bands.value_counts(sort=False).rename_axis(
        "duration_band").rename("trips").reset_index()
    zones = pandas_zones(raw) if (raw / ZONE_FILE).exists() else None
    for name, key in (("pickup", "PULocationID"), ("dropoff", "DOLocationID")):
        table = trips.groupby(key, dropna=False).size().rename("trips").rename_axis(
            "location_id").reset_index().sort_values(["trips", "location_id"], ascending=[False, True])
        if zones is None:
            table["zone"] = "Zone ID"
        else:
            table = table.merge(zones[["LocationID", "Zone"]], left_on="location_id",
                                right_on="LocationID", how="left").rename(columns={"Zone": "zone"})
            table["zone"] = table.zone.fillna("Unmatched lookup")
        tables[f"{name}_zones"] = table

    lengths = ["hour_weekday", "daily", "passengers", "payments", "duration",
               "pickup_zones", "dropoff_zones"]
    for name in lengths:
        if int(tables[name].trips.sum()) != len(trips):
            raise RuntimeError(f"January aggregate failed to reconcile: {name}")
    if int(tables["distance_fare"].trips.sum()) != len(distance_trips):
        raise RuntimeError("January distance and fare records failed to reconcile.")
    tables_path = output / "tables"
    tables_path.mkdir(parents=True, exist_ok=True)
    for name, table in tables.items():
        table.to_csv(tables_path / f"{name}.csv", index=False)

    peak = tables["hour_weekday"].assign(
        trips_per_date=lambda t: t.trips / t.active_dates).nlargest(1, "trips_per_date").iloc[0]
    central = distance_trips.loc[distance_trips.distance.between(1, 20, inclusive="left")]
    summary = {
        "engine": "Pandas", "period": "January 2024", "rows": len(trips),
        "peak_weekday_0_monday": int(peak.weekday), "peak_hour": int(peak.pickup_hour),
        "peak_trips_per_observed_date": float(peak.trips_per_date),
        "overall_median_fare_usd": float(trips.fare.median()),
        "median_wall_clock_duration_min": float(trips.duration_min.median()),
        "distance_fare_pearson": float(distance_trips.distance.corr(distance_trips.fare)),
        "distance_fare_pearson_1_to_under_20_miles": float(central.distance.corr(central.fare)),
        "zones_lookup_used": zones is not None,
    }
    save_json(output / "summary.json", summary)
    plot(tables_path, output / "figures")
    return summary


if __name__ == "__main__":
    raw_path = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else ROOT / "data" / "raw"
    print(reference(raw_path, ROOT / "runs" / "reference"))
