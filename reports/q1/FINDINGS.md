# Q1 2024 Yellow Taxi findings

Spark SQL aggregates from the verified January–March WSL 2 run. The [source audit](source_audit.json) and [ETL audit](etl_audit.json) record the counts and the chart inputs are in [tables](tables/).

| Pickup month | Raw records | Eligible records | Excluded |
|---|---:|---:|---:|
| January | 2,964,624 | 2,963,736 | 888 |
| February | 3,007,526 | 3,006,708 | 818 |
| March | 3,582,628 | 3,581,477 | 1,151 |
| **Q1** | **9,554,778** | **9,551,921** | **2,857** |

The excluded records comprised 56 out-of-month pickups and 2,801 nonpositive durations. Missing pickup or drop-off timestamps accounted for zero exclusions. The Parquet read-back was **9,551,921** rows, with **zero unmatched pickups** and **zero unmatched drop-offs**. February had one excess exact duplicate across all source columns. The ETL preserves those records because there is no stable trip identifier.

- **When people rode.** Thursday 18:00–18:59 had 120,713 pickups across 13 observed Thursdays, or about 9,286 per Thursday. [Pickup time and recorded fares](figures/pickup_time.png)
- **Where people rode.** Midtown Center led pickups with 453,749 trips. Upper East Side North led drop-offs with 432,704. [Zone activity](figures/zones.png)
- **Distance and recorded fares.** Approximate median meter fare was $7.20 below one mile, $12.80 from one to under three miles, and $65.70 from 10 to under 20 miles. Pearson correlation was 0.017 across 9,212,568 valid distance-fare pairs and 0.952 across 7,053,714 pairs from one to under 20 miles. The statistic is sensitive to range. [Distance and fare](figures/distance_fare.png)
- **Fares across hours and days.** Approximate weekday-hour median fare ranged from $11.40 on Saturdays at 08:00 (26,525 fare records) to $23.30 on Wednesdays at 04:00 (3,563). Daily mean recorded fare ranged from $16.71 on February 13 to $22.48 on January 1. These describe recorded meter fares. [Daily table](tables/daily.csv)
- **Trip patterns.** The most common wall-clock duration band was 10 to under 20 minutes (3,515,309 trips). One reported passenger appeared in 6,818,023 trips (71.4%), and credit card was the most frequent payment code (7,257,776 trips, 76.0%). Both shares use all eligible trips, including 751,524 records with missing passenger counts. [Trip characteristics](figures/trip_patterns.png)
