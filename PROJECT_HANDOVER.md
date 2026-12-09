# Project 03 handover

## Objective and verified run

Build a reproducible, single-machine Spark analytics pipeline for January–March 2024 NYC Yellow Taxi trips. January is the development baseline. Q1 is the published analysis period.

| Phase | Verified evidence |
|---|---|
| Environment | WSL 2 Ubuntu on Windows, AMD Ryzen 5 6600H, 16 GB physical RAM, Python 3.12.16, OpenJDK 21, PySpark 4.3.0, and a Linux virtual environment. Spark used `local[4]`, a 4 GiB driver heap, and eight shuffle partitions. |
| Data understanding | Profiled all three source files. Recorded actual sizes, schema, checksums, per-column missing counts, and complete-row duplicates. |
| Cleaning and ETL | The smoke test, January ETL, and Q1 ETL succeeded in WSL. Q1 read back 9,551,921 rows and both lookup joins had zero unmatched keys. |
| Spark SQL | Ran all nine analyses. The January Spark and independent Pandas daily outputs matched for eligible trip counts, fare record counts, and mean fare within tolerance. |
| Benchmarking | Timed four workloads with three repetitions for each of two input sizes. Both sizes returned matching outputs before comparison. |
| Reporting | Published Q1 figures, aggregate tables and audit files, January reference evidence, and benchmark samples. |

## Data and workflow

The project uses the monthly 2024 Yellow Taxi Parquet series from [NYC TLC](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) with its [Yellow Taxi data dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf) and the linked [Taxi Zone Lookup CSV](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv). The [Open Data listing](https://data.cityofnewyork.us/Transportation/2024-Yellow-Taxi-Trip-Data/rwwi-khbc) lists an unspecified license. See the [README](README.md) for source use and reproducibility.

1. `taxi/source.py` downloads or reuses inputs. The inventory preserves the file name, source URL, byte size, checksum, and footer row count. `taxi/profile.py` audits full columns and exact duplicate rows per file.
2. `taxi/etl.py` reads each month with an explicit analytical projection. PySpark uses lazy DataFrames to assign a disposition in priority order, derive wall-clock features, and attach pickup and drop-off zones.
3. Spark aggregates the audit before writing Parquet, verifies that joining zones preserves cardinality, and then reads the output back to check the count. Partition directories are keyed by pickup month. The monthly split earns its place when queries limit the period. The write tasks are repartitioned using month and date.
4. `taxi/analytics.py` queries a trip DataFrame via a temporary view. It collects only grouped result tables to Pandas. `taxi/plots.py` plots those compact exports. `taxi/reference.py` separately recomputes January against the official file.
5. `taxi/benchmark.py` reads the same raw input in both engines, runs equivalent workloads, and compares output keys, counts and sums. Only matching outputs qualify for comparative timing.

## Actual results

| Measure | January | Q1 |
|---|---:|---:|
| Raw records | 2,964,624 | 9,554,778 |
| Eligible records | 2,963,736 | 9,551,921 |
| Excluded records | 888 | 2,857 |
| Parquet read-back | 2,963,736 | 9,551,921 |
| Unmatched pickup zones | 0 | 0 |
| Unmatched drop-off zones | 0 | 0 |

Q1 excluded 56 misplaced pickups and 2,801 nonpositive durations. The busiest weekday-hour was Thursday from 18:00 to 18:59, averaging 9,286 trips across 13 observed Thursdays. Midtown Center led pickups (453,749) and Upper East Side North led drop-offs (432,704). The fare-distance correlation was 0.017 across all valid pairs and 0.952 from one to under 20 miles. [January reference](reports/january/FINDINGS.md) · [Q1 findings and figures](reports/q1/FINDINGS.md)

Pandas was faster for every measured workload and both input sizes in this WSL setup. For Q1, later-pass medians ranged from 0.290 to 1.743 s for Pandas and 0.991 to 1.872 s for Spark. Spark session startup was measured separately at 4.727 s for January and 4.438 s for Q1. The comparison covers these projected inputs and local execution conditions. [Benchmark tables and samples](reports/benchmark/RESULTS.md)

## Decisions and limitations

- The analysis keeps valid timestamp trip records even if a fare, distance, or passenger field is unusual. Individual metrics use their relevant valid records. Record inclusion and fare inclusion have different denominators.
- TLC reports vendor-submitted data. A negative recorded fare can represent an adjustment or another category requiring investigation. The descriptive fare metric excludes it while retaining the underlying eligible trip. The project estimates no operating profit or causal effects.
- Local timestamps support hour and weekday breakdowns. Wall-clock durations near daylight-saving changes can disagree with actual elapsed time. Named-zone results depend on the official lookup and an explicit unmatched group.
- Laptop throughput, file cache, available RAM, Spark JVM warm-up, and Pandas materialization affect timing. Eight shuffle partitions and a 4 GiB heap are initial settings. A local Spark worker pool exercises scheduling and partitioned execution on a single machine.

## Reproduction and verification order

Follow the [WSL 2 Ubuntu commands](README.md#reproduce-in-wsl-2-ubuntu), beginning with the Parquet read/write smoke test. The native Windows attempt stopped at the Parquet write when Hadoop's local filesystem tried to use `winutils.exe` and reported unset `HADOOP_HOME` and `hadoop.home.dir`. The full workflow was then executed in WSL 2.

Reproduce January as `dev-wsl`, compare its daily outputs with the independent Pandas reference, and check the audit before running Q1. For Q1, reconcile all monthly dispositions and the Parquet read-back. Review the benchmark verdict before interpreting timings. The checks cover recorded aggregates and workload parity. The exercises below are for independent practice.

## Core concepts and exercises

| Concept | Exercise to do independently |
|---|---|
| Spark architecture and distributed computing | Explain what the Python process, driver JVM and local task threads do. Then identify what would have to change for separate executor machines. |
| Lazy evaluation and actions | Build a filter and a grouped count without an action. Inspect `.explain("formatted")`, then time a real action and explain the difference. |
| DataFrames and Spark SQL | Recreate the top pickup-zone query in the DataFrame API and compare sorted outputs with SQL. |
| ETL and quality | Add a documented rule for nonfinite distance, count the affected rows, and verify that the headline activity count still reconciles. |
| Partitioning and Parquet | Compare file scans for a January-only filter with and without pickup-month partitioning. Record file counts and the plan's partition filter. |
| Benchmarking | Compare first and later passes, then change shuffle partitions from 8 to 4 or 16. Keep inputs, repetition count, and output parity checks fixed. |

## Interview practice

1. What does `local[4]` configure, and how do driver and executor responsibilities differ on multiple machines?
2. When does a Spark transformation become part of an executing job? Which lines in the benchmark trigger work?
3. How would you confirm a broadcast join from the physical plan? Why is a lookup dimension a suitable candidate here?
4. What is the difference between an execution partition, a shuffle partition setting, a Parquet row group, and a directory partition?
5. How do predicate pushdown and column pruning affect measurements on Parquet?
6. How would you reconcile source counts, mutually exclusive ETL exclusions, join counts, and output counts?
7. Why can a left join increase trip counts, and what check prevents that here?
8. How do Pandas and Spark handle missing values, and which comparisons in this benchmark need a floating-point tolerance?
9. Why might Pandas finish first on a one-month projection? What evidence would justify a conclusion at a larger size?
10. How would you investigate the correlation's sensitivity without silently discarding long-distance trips?
