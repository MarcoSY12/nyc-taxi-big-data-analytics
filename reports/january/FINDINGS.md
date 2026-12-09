# January 2024 Yellow Taxi findings

These January observations were computed in Pandas from the official TLC Parquet file. The raw file metadata were read in PyArrow. The WSL 2 Spark run read back the same eligible row count, and its daily counts and mean fares matched the independent Pandas reference.

| Audit item | Count |
|---|---:|
| Raw records | 2,964,624 |
| Missing pickup or drop-off timestamp | 0 |
| Pickup outside the source month | 18 |
| Nonpositive duration after the month check | 870 |
| Eligible records and Spark Parquet read-back | 2,963,736 |
| Unmatched pickup and drop-off zone keys | 0 in either join |
| Excess exact duplicate rows in the raw file | 0 |
| Eligible records with a missing passenger count | 140,051 |
| Eligible records with duration over 180 minutes, retained | 1,983 |
| Eligible records excluded from the distance metric | 59,613 |
| Eligible records excluded from the recorded fare metric | 37,443 |

- **When trips were most frequent.** Thursday from 18:00 to 18:59 New York time had the highest day-hour average, at 8,471 trips per observed Thursday.
- **Pickup and drop-off activity.** JFK Airport (132) led pickups with 145,185 trips. Upper East Side North (236) led drop-offs with 142,039 trips.
- **Distance and fares.** Median recorded meter fare rose across the distance buckets, from $7.20 below one mile to $66.00 from 10 to under 20 miles. Pearson correlation was 0.018 across valid distance-fare pairs and 0.957 for 1 to under 20 miles. This is a range-sensitive description of the recorded data.
- **Recorded fares across hours and days.** The overall median was $12.80. Among weekday-hour cells, Wednesday at 04:00 had the highest median at $25.40 across 1,263 eligible fare records. Sunday at 09:00 had the lowest median at $10.70 across 10,341 eligible fare records. Daily mean recorded fare ranged from $16.83 on January 20 to $22.48 on January 1. These are metered fare values before any calculation of profit.
- **Duration, passengers, and payment.** Median wall-clock duration was 11.63 minutes. The most common duration band was 10 to under 20 minutes, with 1,080,491 trips. One reported passenger accounted for 2,188,165 records (73.8%). Credit card was the most frequent code, with 2,318,928 records (78.2%). Shares use all eligible trips as the denominator.

[Source audit](source_audit.json) · [Reference summary](summary.json) · [Pandas tables](tables/) · [Figures](figures/) · [Spark audit](spark_etl_audit.json) · [Spark daily table](spark_daily.csv) · [WSL benchmark](../benchmark/RESULTS.md)
