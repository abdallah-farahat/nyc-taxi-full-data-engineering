# Query performance: fact table versus aggregate tables

This document measures why the Serving Layer has aggregate tables, and one optimization that was measured before and after.

## What was measured

Two business questions were answered from the trip-level fact table (`gold.fact_trips`, 83,246,926 rows) and from the aggregate tables built for Power BI.

| Question | Source A (fact) | Source B (aggregate) |
|---|---|---|
| **A.** Trips and revenue by hour of day and taxi type | `gold.fact_trips` | `gold.agg_trips_hourly` |
| **B.** Trips and fare revenue by month and taxi type | `gold.fact_trips` | `gold.agg_trips_daily` joined to `gold.dim_date` |

| Table | Rows | Size (before the new index) |
|---|---|---|
| `gold.fact_trips` (clustered columnstore) | 83,246,926 | about 3.65 GB |
| `gold.agg_trips_daily` | 602,330 | about 110 MB |
| `gold.agg_trips_hourly` | 30,594 | about 2.9 MB |

**Method.** SQL Server 2022 on the local machine, user `datapill_user`, `Set Statistics Time On` and `Set Statistics Io On`. Every query ran 3 times. The script is `benchmark_fact_vs_aggregate.sql`, and the index test is `benchmark_step2_columnstore.sql`.

**Limits of the measurement (stated honestly).**
* The first run of each query is called *first run*, not *cold*. Clearing the cache needs a permission that `datapill_user` does not have, so the cache was not emptied between tests.
* Elapsed time in milliseconds is noisy at this scale (for example 9 ms and 66 ms for the same query). CPU time and the number of pages read are stable, so the conclusions rest mainly on those two.

## Correctness check

The trip counts are identical in all three tables: **83,246,926** in the fact, the hourly aggregate and the daily aggregate.

Money totals are **not** expected to match the fact exactly. By design (decision on negative amounts), the aggregates exclude negative-amount trips from their money sums, while the fact keeps every trip. For example, fare revenue for Yellow in 2025-01 is 58,462,063.28 in the fact and 60,125,227.74 in the aggregate. The timing comparison below therefore compares two queries that answer the same question, but the revenue column is not byte-identical.

## Results

All times are CPU time and elapsed time in milliseconds. *Pages* is the number of logical reads reported by SQL Server. Warm values are the two runs after the first one.

### Question A: demand by hour

| Source | First run (elapsed / CPU) | Warm elapsed | Warm CPU | Pages read (warm) |
|---|---|---|---|---|
| Fact table | 232 / 810 | 83 and 107 | 785 and 999 | about 21,680 |
| `agg_trips_hourly` | 58 / 0 | 9 and 66 | 15 and 16 | **349** |

The aggregate reads about **60 times fewer pages** and uses about **57 times less CPU**.

### Question B: revenue by month, and the optimization

| Source | First run (elapsed / CPU) | Warm elapsed | Warm CPU | Pages read (warm) |
|---|---|---|---|---|
| Fact table | 180 / 421 | 40 and 43 | 362 and 279 | 14,053 |
| `agg_trips_daily`, before the index | 172 / 125 | 131 and 129 | 94 and 109 | 14,045 |
| `agg_trips_daily`, **after** the index | 21 / 16 | **19 and 16** | **15 and 16** | **462** |

**Finding 1.** Before any tuning, the daily aggregate was *slower* than the fact table for question B (about 130 ms against 40 ms). The reason is that the fact table is a clustered columnstore: it reads only the two columns it needs, compressed, with 12 parallel threads. The daily aggregate was a normal row-store table, so SQL Server read all of its 14,045 pages. An aggregate is not automatically faster; it only wins when it removes enough detail or is stored in a format that is cheap to scan.

**The optimization.** A nonclustered columnstore index on the four columns that question B uses:

```sql
Create Nonclustered Columnstore Index ncci_agg_daily
On gold.agg_trips_daily (pickup_date_key, taxi_type_key, trip_count, fare_sum);
```

**Finding 2 (before and after).** With the index, question B on the daily aggregate went from about 130 ms to about 17 ms (**about 7 times faster**), from about 100 ms of CPU to about 15 ms (**about 6.5 times less**), and from 14,045 pages to 462 (**about 30 times fewer**). It is also faster than the fact table (about 17 ms against about 41 ms, and 30 times fewer pages).

## Why this design

* Power BI asks the same few questions again and again (by hour, by day, by month). The aggregates answer them from 30 thousand to 600 thousand rows instead of 83 million.
* The fact table stays available for trip-level detail, so no information is lost.
* The index is created in `sql/03b_create_gold_aggregates.sql`. The sync job empties the table with `Delete From` and reloads it, so the index is kept on every run.

## How to reproduce

1. Run `sql/03b_create_gold_aggregates.sql` and the pipeline so the aggregates exist.
2. Run `benchmark_fact_vs_aggregate.sql` in SSMS and read the **Messages** tab.
3. Run `benchmark_step2_columnstore.sql` to add the index and measure question B again.
