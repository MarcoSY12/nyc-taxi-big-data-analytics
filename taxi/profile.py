import pandas as pd

from .common import save_json, source_files
from .source import inventory


def rules_pandas(frame, month):
    pickup = frame["tpep_pickup_datetime"]
    duration = (frame["tpep_dropoff_datetime"] - pickup).dt.total_seconds() / 60
    start = pd.Timestamp(2024, month, 1)
    end = start + pd.offsets.MonthBegin()
    return duration, {
        "missing_timestamp": pickup.isna() | frame["tpep_dropoff_datetime"].isna(),
        "pickup_outside_source_month": ~(pickup.ge(start) & pickup.lt(end)),
        "nonpositive_duration": duration.le(0),
    }


def profile(raw, months, output):
    result = inventory(raw, months, require_zones=False)
    for month, (path, metadata) in enumerate(zip(source_files(raw, months), result["trip_files"]), 1):
        frame = pd.read_parquet(path)
        duration, rules = rules_pandas(frame, month)
        remaining = pd.Series(True, index=frame.index)
        removed = {}
        for rule, mask in rules.items():
            removed[rule] = int((remaining & mask).sum())
            remaining &= ~mask
        metadata.update({
            "missing_by_column": {key: int(value) for key, value in frame.isna().sum().items()},
            "exact_duplicate_excess_rows": int(frame.duplicated().sum()),
            "removed_in_order": removed,
            "eligible_rows": int(remaining.sum()),
            "flags_on_eligible_rows": {
                "nonpositive_or_nonfinite_distance": int((remaining & ~(
                    frame.trip_distance.gt(0) & frame.trip_distance.lt(float("inf")))).sum()),
                "negative_missing_or_nonfinite_fare": int((remaining & ~(
                    frame.fare_amount.ge(0) & frame.fare_amount.lt(float("inf")))).sum()),
                "duration_over_180_minutes": int((remaining & duration.gt(180)).sum()),
                "zero_passengers": int((remaining & frame.passenger_count.eq(0)).sum()),
                "missing_passengers": int((remaining & frame.passenger_count.isna()).sum()),
            },
        })
        if metadata["rows"] != metadata["eligible_rows"] + sum(removed.values()):
            raise RuntimeError(f"Audit failed to reconcile {path.name}")
        del frame
        print(f"Audited {path.name}: {metadata['rows']:,} raw rows", flush=True)
    save_json(output, result)
    return result
