# Hybrid data architecture benchmark

1000000 historical events, 10000 incoming events, 30 runs for each test.

### Replica of the screenshot: three integer columns, Polars

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 01 CSV + SQL | 13606.959 | 15345.625 | 18.194009 | 1.00x |
| 02 Parquet + SQL | 4993.729 | 5316.125 | 2.243208 | 2.72x |
| 03 Arrow IPC + SQL | 6123.604 | 6420.292 | 1.555299 | 2.22x |
| 04 RAM + SQL | 2037.333 | 2160.208 | 23.117065 | 6.68x |
| 05 RAM + native expressions | 1349.562 | 1514.584 | 23.117065 | 10.08x |
| 06 Parquet + hot RAM delta | 5047.917 | 5285.083 | 2.448419 | 2.70x |
| 07 Partition pruning + Parquet | 5662.479 | 6350.083 | 2.643081 | 2.40x |
| 08 Precomputed history + delta | 806.062 | 970.208 | 0.229034 | 16.88x |
| 09 Precomputed history + summary | 168.188 | 253.625 | 0.000305 | 80.90x |
| 10 Materialized result | 0.072 | 0.074 | 0.000153 | 188438.54x |

Incremental state update, replica:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 855.19 µs |
| Events for each second | 11693342 |
| State bytes | 160 |
| Scan of the history | not needed |

Point lookup, replica:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 160783 | 1.00x |
| Sorted binary search | 29.0 | 5552.30x |
| Direct offset lookup | 3.6 | 44873.95x |

### Our events, stored as they are today, Polars

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 01 CSV + SQL | 35819.375 | 39017.917 | 87.095890 | 1.00x |
| 02 Parquet + SQL | 10817.229 | 12296.125 | 10.141808 | 3.31x |
| 03 Arrow IPC + SQL | 25261.646 | 26412.292 | 18.341401 | 1.42x |
| 04 RAM + SQL | 5828.146 | 6717.208 | 82.066249 | 6.15x |
| 05 RAM + native expressions | 5462.749 | 6922.417 | 82.066249 | 6.56x |
| 06 Parquet + hot RAM delta | 10709.354 | 12045.708 | 10.848641 | 3.34x |
| 07 Partition pruning + Parquet | 11263.916 | 12267.208 | 11.443098 | 3.18x |
| 08 Precomputed history + delta | 775.604 | 941.666 | 0.812563 | 46.18x |
| 09 Precomputed history + summary | 329.542 | 463.583 | 0.000843 | 108.69x |
| 10 Materialized result | 0.099 | 0.102 | 0.000422 | 361963.60x |

Incremental state update, ours-naive:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 728.33 µs |
| Events for each second | 13729983 |
| State bytes | 442 |
| Scan of the history | not needed |

Point lookup, ours-naive:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 240936 | 1.00x |
| Sorted binary search | 29.0 | 8320.18x |
| Direct offset lookup | 3.6 | 67244.13x |

### Our events, in a layout made for the query. Speedup is against the CSV row above

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 02 Parquet, typed, zstd + Polars | 3680.562 | 3849.791 | 9.944275 | 9.73x |
| 02 Parquet, typed, lz4 + Polars | 3016.583 | 3118.667 | 13.789699 | 11.87x |
| 02 Parquet, typed, no compression + Polars | 2639.500 | 2800.959 | 16.662045 | 13.57x |
| 02 Parquet, 4 columns, rows in time order, own reader, 1 thread | 1651.458 | 1671.750 | 15.906084 | 21.69x |
| 02 Parquet, 4 columns, rows in time order, own reader, all cores | 619.438 | 688.292 | 15.906084 | 57.83x |
| 02 Parquet, 4 columns, rows by partition and kind, own reader, 1 thread | 760.500 | 806.084 | 15.425564 | 47.10x |
| 02 Parquet, 4 columns, rows by partition and kind, own reader, all cores | 411.562 | 484.875 | 15.425564 | 87.03x |
| 03 Arrow IPC, typed, no compression + Polars | 3320.917 | 3451.000 | 22.155263 | 10.79x |
| 03 Column file, mapped in the call + loop, 1 thread | 731.250 | 748.375 | 22.153862 | 48.98x |
| 03 Column file, mapped in the call + loop, all cores | 440.542 | 490.834 | 22.153862 | 81.31x |
| 03 Column file, kept mapped + loop, all cores | 218.791 | 249.167 | 22.153862 | 163.71x |
| 04 RAM, typed + Polars SQL | 4331.688 | 4671.375 | 22.153854 | 8.27x |
| 04 RAM, SQL text parsed in the call + clustered sums, 1 thread | 121.708 | 127.250 | 15.413078 | 294.31x |
| 04 RAM, SQL text parsed in the call + clustered sums, all cores | 66.584 | 118.666 | 15.413078 | 537.96x |
| 04 RAM, typed, 64-bit numbers + Polars SQL | 3801.604 | 3992.125 | 29.859543 | 9.42x |
| 05 RAM, typed + Polars native | 1620.771 | 1722.458 | 22.153854 | 22.10x |
| 05 RAM, arrays + loop, 1 thread | 520.979 | 529.500 | 22.153854 | 68.75x |
| 05 RAM, arrays + loop, all cores | 213.812 | 240.958 | 22.153854 | 167.53x |
| 05 RAM, clustered by kind + sums, 1 thread | 113.709 | 116.625 | 15.413078 | 315.01x |
| 05 RAM, clustered by kind + sums, all cores | 48.334 | 65.333 | 15.413078 | 741.09x |
| 06 Parquet, typed + Polars, and RAM delta + loop | 2652.375 | 2822.792 | 16.734715 | 13.50x |
| 06 Parquet, rows by partition and kind, own reader, and RAM delta + loop | 419.209 | 513.750 | 15.491632 | 85.45x |
| 06 Column file, mapped in the call, and RAM delta + loop | 446.958 | 477.958 | 22.153862 | 80.14x |
| 06 Clustered file, mapped in the call, and RAM delta + loop | 275.855 | 358.000 | 15.479721 | 129.85x |
| 07 Clustered file, mapped in the call + sums, 1 thread | 310.021 | 315.500 | 15.413094 | 115.54x |
| 07 Clustered file, mapped in the call + sums, all cores | 283.917 | 372.958 | 15.413094 | 126.16x |
| 07 Clustered file, kept mapped + sums, 1 thread | 111.625 | 114.375 | 15.413094 | 320.89x |
| 07 Clustered file, kept mapped + sums, all cores | 45.791 | 59.750 | 15.413094 | 782.23x |
| 08 Stored state of the history + loop over the delta | 7.342 | 7.358 | 0.219711 | 4878.78x |
| 09 Stored state of the history + stored state of the delta | 0.058 | 0.059 | 0.000732 | 613695.39x |
| 10 Stored result | 0.015 | 0.015 | 0.000366 | 2325084.18x |

Incremental state update, our events, one `push` for each event:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 9.45 µs |
| Events for each second | 1057734871 |
| State bytes | 384 |
| Scan of the history | not needed |

Point lookup, one issue of 6000 by its key:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 54642 | 1.00x |
| Sorted binary search | 146.9 | 372.08x |
| Hash map | 27.4 | 1992.99x |
| Direct offset (the event holds the position) | 3.4 | 15991.17x |

### Our events in SQLite. Speedup is against the same CSV row

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| SQLite, table as today, scan | 231382.291 | 236463.917 | 113.269531 | 0.15x |
| SQLite, table as today, covering index (kind, ts) | 51100.042 | 51948.958 | 147.367188 | 0.70x |
| SQLite, integer codes, scan | 244957.084 | 257164.584 | 147.367188 | 0.15x |
| SQLite, integer codes, covering index (kind, ts) | 57541.730 | 58005.083 | 169.785156 | 0.62x |
| SQLite, summary table kept by a trigger | 29.883 | 30.208 | 169.785156 | 1198.67x |
| SQLite, stored result table | 2.390 | 2.417 | 169.785156 | 14984.97x |
| SQLite, insert 10,000 events, summary trigger on (not a query) | 19538.833 | 20267.000 | 0.000000 | 1.83x |
| SQLite, insert 10,000 events, no trigger (not a query) | 8421.875 | 8488.833 | 0.000000 | 4.25x |
