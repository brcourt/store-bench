# Hybrid ladder: naive results

Baseline record, taken on 2026-12-18 before any optimization of our own data.
Machine: Apple M1 Pro, 10 cores, 16 GB, macOS 26.5.2.

Three runs of the same ladder are below, next to the numbers in the screenshot
(`IMG_1873.jpeg`):

1. `hybrid_replica.py`: Python 3.9.6, Polars 1.36.1, three integer columns.
2. `src/bin/hybrid.rs`, replica data: Rust, Polars 0.55.2, the same three columns.
3. `src/bin/hybrid.rs`, our events: the seven columns of `src/main.rs`, strings as strings.

"Naive" means plain Polars calls with default settings. No row in this file
uses a data layout or a query made for speed.

## What the ladder measures

One aggregate query, answered ten ways. Each row is 30 runs; the table gives
the median and the 95th percentile in microseconds. "MiB" is the size of the
file or the memory that the row reads. "Speedup" is against row 01.

| Row | What runs in the timed call |
|---|---|
| 01 to 03 | Scan one file of all 1,010,000 events (CSV, Parquet, Arrow IPC) with SQL |
| 04, 05 | The same query on a frame in memory, as SQL and as native expressions |
| 06 | Parquet file of the 1,000,000 old events, plus the 10,000 new ones in memory |
| 07 | Old events in one Parquet file for each partition; the filter skips 4 of 12 |
| 08 | Stored result for the old events; aggregate only the new events; merge |
| 09 | Stored result for the old events and stored result for the new ones; merge |
| 10 | Return the stored final result. No query runs |

The replica query:

```sql
SELECT category, SUM(value) AS value FROM events
WHERE ts >= <start of partition 5> GROUP BY category ORDER BY category
```

The query on our events:

```sql
SELECT kind, SUM(tokens), SUM(cost_micros), COUNT(*) FROM events
WHERE ts >= <start of partition 5> GROUP BY kind ORDER BY kind
```

## What the screenshot fixes, and what is a guess

Fixed by the numbers in the screenshot:

- Three 8-byte columns. 23.117065 MiB is exactly 1,010,000 x 24 bytes. The replica gives the same figure.
- A result of 160 bytes. Rows 08, 09 and 10 are 240,160, 320 and 160 bytes. The replica gives the same three figures.
- A CSV file of 18.17 MiB. The replica's is 18.19 MiB.

Guessed:

- The column values. `ts = 1,700,000,000 + i`, `category = i % 10`, `value = (i * 7919) % 100,000`. The screenshot's Parquet file is 1.89 MiB and the replica's is 2.25 MiB, so the original data compresses a little better.
- The query: 10 groups and one sum (10 x 2 x 8 = 160 bytes), with a time filter so that row 07 has partitions to skip.
- Row 07. In the screenshot it is 1.4 times faster than row 02. In the replica it is slower than row 02: to open 8 small files costs more than the 4 skipped files save. The original must prune more, or lay the partitions out in another way.
- The engine. Polars fits the output, but the screenshot does not name it.

## Screenshot against the two replicas

Median, microseconds.

| Architecture | Screenshot | Python replica | Rust replica |
|---|---:|---:|---:|
| 01 CSV + SQL | 10453.65 | 11265.90 | 14051.54 |
| 02 Parquet + SQL | 3780.42 | 4052.15 | 4953.75 |
| 03 Arrow IPC + SQL | 3406.56 | 5585.19 | 6095.04 |
| 04 RAM + SQL | 1066.10 | 1629.58 | 2181.04 |
| 05 RAM + native expressions | 958.02 | 1609.88 | 1377.40 |
| 06 Parquet + hot RAM delta | 3635.17 | 4031.33 | 4961.33 |
| 07 Partition pruning + Parquet | 2690.33 | 4560.58 | 5733.65 |
| 08 Precomputed history + delta | 1074.81 | 977.88 | 785.42 |
| 09 Precomputed history + summary | 301.00 | 256.29 | 164.04 |
| 10 Materialized result | 0.31 | 0.12 | 0.07 |

Speedup against row 01.

| Architecture | Screenshot | Python replica | Rust replica |
|---|---:|---:|---:|
| 02 Parquet + SQL | 2.77x | 2.78x | 2.84x |
| 03 Arrow IPC + SQL | 3.07x | 2.02x | 2.31x |
| 04 RAM + SQL | 9.81x | 6.91x | 6.44x |
| 05 RAM + native expressions | 10.91x | 7.00x | 10.20x |
| 06 Parquet + hot RAM delta | 2.88x | 2.79x | 2.83x |
| 07 Partition pruning + Parquet | 3.89x | 2.47x | 2.45x |
| 08 Precomputed history + delta | 9.73x | 11.52x | 17.89x |
| 09 Precomputed history + summary | 34.73x | 43.96x | 85.66x |
| 10 Materialized result | 33451.67x | 90127.16x | 193480.78x |

The side sections.

| Measure | Screenshot | Python replica | Rust replica |
|---|---:|---:|---:|
| Fold 10,000 new events into the state | 1144.46 µs | 970.96 µs | 814.12 µs |
| State bytes | 160 | 160 | 160 |
| Lookup: DataFrame filter | 108771 ns | 221199 ns | 166281 ns |
| Lookup: sorted binary search | 333 ns | 947 ns | 29.0 ns |
| Lookup: direct offset | 125 ns | 92 ns | 3.6 ns |

The numbers in the screenshot are real. A plain script on other hardware gives
the same order and almost the same ratios. The rows that differ most (03, 07)
are the rows where the replica had to guess the file layout.

Three points about what the ladder shows:

- Rows 08 and 09 measure the fixed cost of a Polars call, not the data. Row 04 aggregates 1,010,000 rows in 1.6 ms. Row 08 aggregates 10,000 rows in 1.0 ms.
- Row 10 is a dictionary lookup that returns an object made before the clock starts. Its speedup is a lookup divided by a CSV parse.
- The Rust lookups are 30 and 25 times faster than the Python ones because the Python numbers are the cost of one interpreter call.

## The Rust build needs three things to equal Python

The first Rust run was 2 to 4 times slower than Python on rows 01 to 03.

| Change | Effect |
|---|---|
| Polars `simd` feature (needs `RUSTC_BOOTSTRAP=1` on a stable compiler) | CSV 43.7 ms to 13.9 ms |
| Parquet row groups of 122,880 rows, as the Python writer makes | Parquet 7.3 ms to 5.0 ms |
| Arrow IPC in batches of 262,144 rows, as the Python writer makes | IPC 11.7 ms to 6.1 ms |

`mimalloc`, thin LTO and the streaming engine made no difference that the run
could show. `mimalloc` and LTO stay in the build.

## Python replica, full output

```
============================================================================================
HYBRID DATA ARCHITECTURE BENCHMARK
============================================================================================
Historical events: 1,000,000
Incoming events:   10,000
Total events:      1,010,000
Runs per test:     30

Completed: 01 CSV + SQL
Completed: 02 Parquet + SQL
Completed: 03 Arrow IPC + SQL
Completed: 04 RAM + SQL
Completed: 05 RAM + native expressions
Completed: 06 Parquet + hot RAM delta
Completed: 07 Partition pruning + Parquet
Completed: 08 Precomputed history + delta
Completed: 09 Precomputed history + summary
Completed: 10 Materialized result

============================================================================================
ARCHITECTURE PERFORMANCE
============================================================================================
Architecture                             Median us      P95 us         MiB     Speedup
--------------------------------------------------------------------------------------------
01 CSV + SQL                              11265.90    11924.12   18.194009       1.00x
02 Parquet + SQL                           4052.15     4412.50    2.247252       2.78x
03 Arrow IPC + SQL                         5585.19     5884.17    1.555299       2.02x
04 RAM + SQL                               1629.58     1759.46   23.117065       6.91x
05 RAM + native expressions                1609.88     1823.50   23.117065       7.00x
06 Parquet + hot RAM delta                 4031.33     4155.54    2.452876       2.79x
07 Partition pruning + Parquet             4560.58     4748.79    2.642983       2.47x
08 Precomputed history + delta              977.88     1169.04    0.229034      11.52x
09 Precomputed history + summary            256.29      361.08    0.000305      43.96x
10 Materialized result                        0.12        0.17    0.000153   90127.16x

============================================================================================
INCREMENTAL STATE UPDATE
============================================================================================
New events:        10,000
Historical events: 1,000,000
Update latency:    970.96 us
Events/sec:        10,299,101
State bytes:       160
Historical rescanning: Not required

============================================================================================
POINT LOOKUP OPTIMIZATION
============================================================================================
DataFrame filter                          221199 ns
Sorted binary search                         947 ns
Direct offset lookup                          92 ns

Indexed speedup: 233.56x
Direct speedup:  2,408.69x

All results verified identical.
Benchmark files: data/replica-py
```

## Rust, full output

The first table is the replica data. The second is our events, stored as
`src/main.rs` stores them today. This second table is the baseline for the
optimization work.

1000000 historical events, 10000 incoming events, 30 runs for each test.

### Replica of the screenshot: three integer columns, Polars

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 01 CSV + SQL | 14051.54 | 15742.46 | 18.194009 | 1.00x |
| 02 Parquet + SQL | 4953.75 | 5264.75 | 2.243208 | 2.84x |
| 03 Arrow IPC + SQL | 6095.04 | 6414.62 | 1.555299 | 2.31x |
| 04 RAM + SQL | 2181.04 | 2477.33 | 23.117065 | 6.44x |
| 05 RAM + native expressions | 1377.40 | 1458.21 | 23.117065 | 10.20x |
| 06 Parquet + hot RAM delta | 4961.33 | 5198.29 | 2.448419 | 2.83x |
| 07 Partition pruning + Parquet | 5733.65 | 6037.50 | 2.643081 | 2.45x |
| 08 Precomputed history + delta | 785.42 | 978.38 | 0.229034 | 17.89x |
| 09 Precomputed history + summary | 164.04 | 255.46 | 0.000305 | 85.66x |
| 10 Materialized result | 0.07 | 0.07 | 0.000153 | 193480.78x |

Incremental state update, replica:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 814.12 µs |
| Events for each second | 12283134 |
| State bytes | 160 |
| Scan of the history | not needed |

Point lookup, replica:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 166281 | 1.00x |
| Sorted binary search | 29.0 | 5742.14x |
| Direct offset lookup | 3.6 | 46408.25x |

### Our events, stored as they are today, Polars

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 01 CSV + SQL | 35796.94 | 38361.46 | 87.095890 | 1.00x |
| 02 Parquet + SQL | 11037.60 | 12397.00 | 10.141808 | 3.24x |
| 03 Arrow IPC + SQL | 25102.65 | 26297.83 | 18.341401 | 1.43x |
| 04 RAM + SQL | 5734.15 | 6829.46 | 82.066249 | 6.24x |
| 05 RAM + native expressions | 5526.33 | 6851.00 | 82.066249 | 6.48x |
| 06 Parquet + hot RAM delta | 11072.75 | 12201.92 | 10.848641 | 3.23x |
| 07 Partition pruning + Parquet | 11537.00 | 13564.38 | 11.443098 | 3.10x |
| 08 Precomputed history + delta | 736.92 | 835.29 | 0.812563 | 48.58x |
| 09 Precomputed history + summary | 334.90 | 414.50 | 0.000843 | 106.89x |
| 10 Materialized result | 0.10 | 0.10 | 0.000422 | 359616.42x |

Incremental state update, ours-naive:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 796.56 µs |
| Events for each second | 12553943 |
| State bytes | 442 |
| Scan of the history | not needed |

Point lookup, ours-naive:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 244954 | 1.00x |
| Sorted binary search | 30.4 | 8064.33x |
| Direct offset lookup | 3.7 | 66799.55x |
