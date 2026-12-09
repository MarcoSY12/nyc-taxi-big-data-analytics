# Pandas and PySpark benchmark

Measured on WSL 2 Ubuntu on a Ryzen 5 6600H laptop with 16 GB physical RAM. The repository and Parquet inputs were on a Windows drive mounted in WSL. The run used Python 3.12.16, Pandas 2.3.3, PyArrow 21.0.0, OpenJDK 21, and PySpark 4.3.0 with one local Spark session per size, four local task threads, a 4 GiB driver heap, and eight shuffle partitions.

| Input | Raw rows | Compressed bytes | Output check | Spark startup (s) |
|---|---:|---:|---|---:|
| January | 2,964,624 | 49,961,641 | Outputs matched | 4.727 |
| January–March | 9,554,778 | 160,389,205 | Outputs matched | 4.438 |

| Input | Workload | Pandas first (s) | Spark first (s) | Pandas later median (s) | Spark later median (s) |
|---|---|---:|---:|---:|---:|
| January | Load and checksum | 0.124 | 3.006 | 0.073 | 0.559 |
| January | Filter and summarize | 0.122 | 0.690 | 0.116 | 0.541 |
| January | Group by pickup ID | 0.146 | 1.132 | 0.140 | 0.702 |
| January | Join lookup and group by zone | 0.558 | 1.937 | 0.555 | 0.865 |
| January–March | Load and checksum | 0.426 | 4.806 | 0.290 | 1.246 |
| January–March | Filter and summarize | 0.436 | 1.380 | 0.335 | 0.991 |
| January–March | Group by pickup ID | 0.527 | 2.067 | 0.502 | 1.611 |
| January–March | Join lookup and group by zone | 1.986 | 3.331 | 1.743 | 1.872 |

Each workload starts from the same raw Parquet files and reads the same three trip columns. Spark actions materialize the output within each workload timer. The zone lookup is prepared before timing. Both sizes passed the benchmark’s exact key and count checks and its floating-point aggregate checks for every repeat.

Three repetitions ran per workload. The later median uses passes two and three. Each engine starts in a fresh process for each size, with Pandas running before Spark. The OS cache was left alone, and later workload first passes could use a warm JVM or file cache. The first pass is therefore an execution-order measurement. Spark startup covers session creation and is excluded from workload timings.

Pandas finished faster for every tested workload, size, and reported pass summary. The Q1 zone join narrowed the later-pass gap to 1.743 s versus 1.872 s. The compact input projection fit Pandas in this run. Spark task scheduling and execution overhead are plausible contributors to the gap, and the experiment did not isolate their individual effects. These results apply to this workload and setup.

[Generated comparison JSON](comparison.json) · [Exact summary timings CSV](timings.csv) · [All 48 samples](samples.csv)
