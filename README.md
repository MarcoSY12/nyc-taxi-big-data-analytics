# NYC Yellow Taxi Big Data Analytics

Process official NYC Taxi & Limousine Commission (TLC) Yellow Taxi trips with PySpark and Spark SQL. The project audits monthly Parquet files, cleans and joins trip records to taxi zones, writes partitioned Parquet, and compares equivalent Pandas and Spark workloads.

The verified January–March 2024 run processed **9,554,778 raw records** and retained **9,551,921** after timestamp checks. The Parquet read-back matched, and both zone joins had zero unmatched records. The busiest weekday-hour was **Thursday at 18:00 New York time**, averaging **9,286 trips** across 13 Thursdays. Both benchmark sizes returned matching outputs, and Pandas finished faster in every measured workload on this setup. [Q1 findings](reports/q1/FINDINGS.md) · [Benchmark results](reports/benchmark/RESULTS.md) · [Project handover](PROJECT_HANDOVER.md)

![Q1 trips per observed date and median recorded meter fare by weekday and hour](reports/q1/figures/pickup_time.png)

## Project layout

| Path | Role |
|---|---|
| `taxi/source.py`, `taxi/profile.py` | Download official inputs and audit schemas, checksums, missing values, and duplicates |
| `taxi/etl.py`, `taxi/analytics.py` | Clean and enrich trips, write Parquet, and run nine Spark SQL queries |
| `taxi/plots.py`, `taxi/reference.py` | Plot aggregates and independently compute the January results in Pandas |
| `taxi/benchmark.py` | Time matched workloads and guard Pandas memory use |
| `notebooks/01_nyc_taxi_review.ipynb` | Explore Q1 and check January Spark results against Pandas |
| `reports/` | Publish small audits, charts, aggregate tables, and benchmark results |
| `data/`, `runs/`, `.spark/` | Local inputs, generated outputs, and Spark scratch space excluded from Git |

## Data sources

| TLC input | Raw rows | Bytes |
|---|---:|---:|
| January 2024 Yellow Taxi Parquet | 2,964,624 | 49,961,641 |
| February 2024 Yellow Taxi Parquet | 3,007,526 | 50,349,284 |
| March 2024 Yellow Taxi Parquet | 3,582,628 | 60,078,280 |
| Taxi Zone Lookup CSV | 265 | 12,331 |

The monthly files shared the same observed 19-column schema. The [Q1 source audit](reports/q1/source_audit.json) records each file's schema, source URL, byte size, SHA-256, row count, null counts, and quality checks. TLC publishes vendor-submitted data and disclaims its accuracy. The corresponding NYC Open Data listing shows an unspecified dataset license. [TLC files and lookup](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) · [Yellow Taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) · [2024 Open Data listing](https://data.cityofnewyork.us/Transportation/2024-Yellow-Taxi-Trip-Data/rwwi-khbc) · [NYC.gov terms](https://www.nyc.gov/main/terms-of-use)

## Reproduce in WSL 2 Ubuntu

The verified machine used Windows with WSL 2 Ubuntu, a Ryzen 5 6600H, 16 GB physical RAM, Python 3.12.16, OpenJDK 21, and PySpark 4.3.0. Spark ran on one machine with `local[4]`, a 4 GiB driver heap, and eight shuffle partitions. The benchmark ran with the repository and data on a Windows drive mounted in WSL and the virtual environment in the Ubuntu home directory. [WSL installation](https://learn.microsoft.com/en-us/windows/wsl/install) · [Spark 4.3.0 requirements](https://spark.apache.org/docs/4.3.0/)

Open the repository root in an Ubuntu terminal or VS Code connected to WSL. With Python 3.12, Python's venv support, and OpenJDK 21 available, use the following commands.

```bash
python3.12 --version
java -version
export JAVA_HOME="$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")"
python3.12 -m venv ~/.venvs/nyc-taxi
source ~/.venvs/nyc-taxi/bin/activate
python -m pip install -r requirements.txt
python -m pip check
python -m taxi smoke
```

Proceed when the smoke test reports that Parquet read/write worked. The native Windows run started Spark but failed at `write.parquet()`. Hadoop's `RawLocalFileSystem.setPermission` tried to locate `winutils.exe`, and the exception reported unset `HADOOP_HOME` and `hadoop.home.dir`. WSL 2 Ubuntu was the environment used for the successful run. [Apache Hadoop Windows notes](https://cwiki.apache.org/confluence/display/HADOOP2/WindowsProblems)

### January development

```bash
python -m taxi download --months 1
python -m taxi profile --months 1 --run dev-wsl
python -m taxi etl --months 1 --run dev-wsl
python -m taxi analyze --months 1 --run dev-wsl
python -m taxi plot --months 1 --run dev-wsl
python -m taxi.reference
```

Check the audit and tables in `runs/dev-wsl/01-months/` and the reference in `runs/reference/`. If the downloader cannot reach TLC, place the official files with their original names in `data/raw/` and rerun it to inventory the files. Use a fresh `--run` name when rerunning ETL against an existing output directory.

### Q1 analysis and benchmarks

```bash
python -m taxi download --months 3
python -m taxi profile --months 3 --run q1
python -m taxi etl --months 3 --run q1
python -m taxi analyze --months 3 --run q1
python -m taxi plot --months 3 --run q1
python -m taxi benchmark --sizes 1 3 --repeats 3 --run q1
```

Q1 outputs are written to `runs/q1/03-months/` and the benchmark verdict to `runs/q1/benchmark/comparison.json`. Open the notebook with the WSL Python kernel or run `python -m jupyterlab`. The notebook can review the published report files on a fresh checkout.

## Cleaning and interpretation

| Decision | Effect |
|---|---|
| Keep pickups within the source month | Exclude misplaced pickups while allowing drop-offs after month end |
| Exclude missing timestamps and nonpositive durations | Assign one reason per removed row in rule order |
| Preserve suspicious values in eligible trips | Flag long durations and missing or zero passenger counts. Exclude invalid distances or fares from the corresponding metrics |
| Audit full-row matches per file | Preserve records because the source has no stable trip ID. February had one excess exact match |
| Use New York wall-clock timestamps | Derive pickup hour and weekday. Durations around daylight-saving changes can differ from elapsed time |
| Join the unique-ID lookup twice | Preserve trip counts and audit unmatched keys |
| Write Parquet by `pickup_month` | Support month-based partition pruning |

Fare comparisons use recorded meter fare in USD. `total_amount` includes other recorded components and excludes cash tips. The source supplies no expense data for computing profit. The results describe the recorded trips and support no causal inference. [TLC data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

## What the benchmark measures

Both engines start each timed workload from the same three-column projection. They load and checksum values, filter and summarize, group the filtered trips by pickup ID, and join the filtered trips to the lookup before aggregating by zone name. Spark materializes the result within the timer. Counts and group keys must match exactly, and floating-point aggregates use a tolerance.

The first pass and later-pass median are reported separately for three repetitions at each size. Each engine starts in a fresh process per size, Pandas runs first, and the OS file cache is left alone. The first pass can therefore benefit from caching. Spark session startup is timed separately. Pandas was faster on this laptop for the tested projections and inputs. These measurements provide no ranking for larger datasets, different cache conditions, or multi-node clusters. [Timings and benchmark design](reports/benchmark/RESULTS.md)
