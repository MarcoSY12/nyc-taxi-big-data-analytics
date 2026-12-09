import csv
import hashlib
import shutil
from urllib.request import urlopen

import pandas as pd
import pyarrow.parquet as pq

from .common import CDN, COLUMN_TYPES, save_json, source_files

ZONE_FILE = "taxi_zone_lookup.csv"


def zone_rows(path):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    result = [(int(row["LocationID"]), row["Borough"], row["Zone"], row["service_zone"])
              for row in rows]
    if not result or len({row[0] for row in result}) != len(result):
        raise ValueError(f"Taxi zone lookup must have unique IDs and at least one row: {path}")
    return result


def inventory(raw, months, require_zones=True):
    results = []
    for path in source_files(raw, months):
        with pq.ParquetFile(path) as parquet, path.open("rb") as handle:
            missing = set(COLUMN_TYPES).difference(parquet.schema_arrow.names)
            if missing:
                raise ValueError(f"{path.name} is missing required fields: {sorted(missing)}")
            results.append({
                "file": path.name,
                "url": f"{CDN}/trip-data/{path.name}",
                "bytes": path.stat().st_size,
                "sha256": hashlib.file_digest(handle, "sha256").hexdigest(),
                "rows": parquet.metadata.num_rows,
                "row_groups": parquet.metadata.num_row_groups,
                "schema": {field.name: str(field.type) for field in parquet.schema_arrow},
            })
    lookup = raw / ZONE_FILE
    zones = None
    if require_zones or lookup.exists():
        with lookup.open("rb") as handle:
            zones = {
                "file": lookup.name, "url": f"{CDN}/misc/{lookup.name}",
                "rows": len(zone_rows(lookup)), "bytes": lookup.stat().st_size,
                "sha256": hashlib.file_digest(handle, "sha256").hexdigest(),
                "schema": {"LocationID": "int", "Borough": "string", "Zone": "string",
                           "service_zone": "string"},
            }
    return {"trip_files": results, "zone_lookup": zones}


def download(raw, months):
    raw.mkdir(parents=True, exist_ok=True)
    paths = [(path, "trip-data") for path in source_files(raw, months)]
    paths.append((raw / ZONE_FILE, "misc"))
    for path, folder in paths:
        if path.exists():
            print(f"Using existing {path.name}", flush=True)
            continue
        staging = path.with_suffix(".part")
        url = f"{CDN}/{folder}/{path.name}"
        print(f"Downloading {url}", flush=True)
        try:
            with urlopen(url, timeout=60) as reply, staging.open("xb") as handle:
                shutil.copyfileobj(reply, handle, length=1024 * 1024)
            if folder == "trip-data":
                with pq.ParquetFile(staging) as parquet:
                    if parquet.metadata.num_rows == 0:
                        raise ValueError("Parquet file has no rows.")
            else:
                zone_rows(staging)
            staging.replace(path)
        except FileExistsError:
            raise RuntimeError(f"Partial file already exists. Check {staging} before retrying.") from None
        except Exception:
            staging.unlink(missing_ok=True)
            raise
    save_json(raw / f"inventory-{months:02d}.json", inventory(raw, months))


def pandas_zones(raw):
    return pd.DataFrame(zone_rows(raw / ZONE_FILE),
                        columns=["LocationID", "Borough", "Zone", "service_zone"])
