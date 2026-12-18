# Hybrid data architecture benchmark

1000000 historical events, 10000 incoming events, 30 runs for each test.

### Replica of the screenshot: three integer columns, Polars

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 01 CSV + SQL | 13894.709 | 16278.667 | 18.194009 | 1.00x |
| 02 Parquet + SQL | 4940.958 | 5266.667 | 2.243208 | 2.81x |
| 03 Arrow IPC + SQL | 6176.458 | 6711.416 | 1.555299 | 2.25x |
| 04 RAM + SQL | 2158.167 | 2479.792 | 23.117065 | 6.44x |
| 05 RAM + native expressions | 1401.208 | 1535.792 | 23.117065 | 9.92x |
| 06 Parquet + hot RAM delta | 5032.396 | 5285.708 | 2.448419 | 2.76x |
| 07 Partition pruning + Parquet | 5543.354 | 6313.833 | 2.643081 | 2.51x |
| 08 Precomputed history + delta | 810.417 | 951.708 | 0.229034 | 17.15x |
| 09 Precomputed history + summary | 162.208 | 236.250 | 0.000305 | 85.66x |
| 10 Materialized result | 0.073 | 0.076 | 0.000153 | 189688.85x |

Incremental state update, replica:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 780.73 µs |
| Events for each second | 12808542 |
| State bytes | 160 |
| Scan of the history | not needed |

Point lookup, replica:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 161866 | 1.00x |
| Sorted binary search | 28.9 | 5593.65x |
| Direct offset lookup | 3.6 | 45163.55x |

### Our events, stored as they are today, Polars

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 01 CSV + SQL | 38001.291 | 39985.500 | 87.095890 | 1.00x |
| 02 Parquet + SQL | 10934.396 | 13252.167 | 10.141808 | 3.48x |
| 03 Arrow IPC + SQL | 25190.438 | 26294.042 | 18.341401 | 1.51x |
| 04 RAM + SQL | 5605.333 | 6799.750 | 82.066249 | 6.78x |
| 05 RAM + native expressions | 5498.938 | 6555.083 | 82.066249 | 6.91x |
| 06 Parquet + hot RAM delta | 10776.896 | 12384.959 | 10.848641 | 3.53x |
| 07 Partition pruning + Parquet | 11446.916 | 12858.666 | 11.443098 | 3.32x |
| 08 Precomputed history + delta | 766.167 | 913.750 | 0.812563 | 49.60x |
| 09 Precomputed history + summary | 295.854 | 557.666 | 0.000843 | 128.45x |
| 10 Materialized result | 0.102 | 0.102 | 0.000422 | 374396.96x |

Incremental state update, ours-naive:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 766.48 µs |
| Events for each second | 13046672 |
| State bytes | 442 |
| Scan of the history | not needed |

Point lookup, ours-naive:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 245218 | 1.00x |
| Sorted binary search | 28.9 | 8486.23x |
| Direct offset lookup | 3.6 | 68439.30x |

### Our events, in a layout made for the query. Speedup is against the CSV row above

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| 02 Parquet, typed, zstd + Polars | 3989.104 | 4299.917 | 9.944275 | 9.53x |
| 02 Parquet, typed, lz4 + Polars | 3205.021 | 3333.250 | 13.789699 | 11.86x |
| 02 Parquet, typed, no compression + Polars | 2873.208 | 3041.792 | 16.662045 | 13.23x |
| 02 Parquet, 4 columns, rows in time order, own reader, 1 thread | 1765.042 | 2053.166 | 15.906084 | 21.53x |
| 02 Parquet, 4 columns, rows in time order, own reader, all cores | 689.833 | 788.000 | 15.906084 | 55.09x |
| 02 Parquet, 4 columns, rows by partition and kind, own reader, 1 thread | 817.375 | 867.875 | 15.425564 | 46.49x |
| 02 Parquet, 4 columns, rows by partition and kind, own reader, all cores | 483.021 | 556.958 | 15.425564 | 78.67x |
| 03 Arrow IPC, typed, no compression + Polars | 3619.250 | 3988.791 | 22.155263 | 10.50x |
| 03 Column file, mapped in the call + loop, 1 thread | 795.375 | 856.792 | 22.153862 | 47.78x |
| 03 Column file, mapped in the call + loop, all cores | 470.896 | 508.625 | 22.153862 | 80.70x |
| 03 Column file, kept mapped + loop, all cores | 197.021 | 257.292 | 22.153862 | 192.88x |
| 04 RAM, typed + Polars SQL | 4609.542 | 4952.500 | 22.153854 | 8.24x |
| 04 RAM, SQL text parsed in the call + clustered sums, 1 thread | 124.313 | 126.209 | 15.413078 | 305.69x |
| 04 RAM, SQL text parsed in the call + clustered sums, all cores | 93.875 | 140.042 | 15.413078 | 404.81x |
| 04 RAM, typed, 64-bit numbers + Polars SQL | 4162.938 | 4361.083 | 29.859543 | 9.13x |
| 05 RAM, typed + Polars native | 1819.959 | 2034.084 | 22.153854 | 20.88x |
| 05 RAM, arrays + loop, 1 thread | 525.604 | 569.042 | 22.153854 | 72.30x |
| 05 RAM, arrays + loop, all cores | 158.541 | 178.542 | 22.153854 | 239.69x |
| 05 RAM, clustered by kind + sums, 1 thread | 122.166 | 125.041 | 15.413078 | 311.06x |
| 05 RAM, clustered by kind + sums, all cores | 64.271 | 74.500 | 15.413078 | 591.27x |
| 05 RAM, clustered, 16-bit numbers + sums, 1 thread | 59.125 | 59.458 | 11.560234 | 642.73x |
| 05 RAM, clustered, 16-bit numbers + sums, all cores | 50.187 | 66.334 | 11.560234 | 757.19x |
| 06 Parquet, typed + Polars, and RAM delta + loop | 3009.521 | 3252.333 | 16.734715 | 12.63x |
| 06 Parquet, rows by partition and kind, own reader, and RAM delta + loop | 496.938 | 636.084 | 15.491632 | 76.47x |
| 06 Column file, mapped in the call, and RAM delta + loop | 478.980 | 543.375 | 22.153862 | 79.34x |
| 06 Clustered file, mapped in the call, and RAM delta + loop | 308.355 | 352.875 | 15.479721 | 123.24x |
| 07 Clustered file, mapped in the call + sums, 1 thread | 343.667 | 357.667 | 15.413094 | 110.58x |
| 07 Clustered file, mapped in the call + sums, all cores | 302.521 | 359.833 | 15.413094 | 125.62x |
| 07 Clustered file, kept mapped + sums, 1 thread | 117.230 | 126.083 | 15.413094 | 324.16x |
| 07 Clustered file, kept mapped + sums, all cores | 52.063 | 72.500 | 15.413094 | 729.91x |
| 08 Stored state of the history + loop over the delta | 7.407 | 7.684 | 0.219711 | 5130.26x |
| 09 Stored state of the history + stored state of the delta | 0.065 | 0.071 | 0.000732 | 582302.46x |
| 09 Running sums for each kind: any time window, exact | 0.692 | 0.709 | 23.117310 | 54877.18x |
| 10 Stored result | 0.015 | 0.016 | 0.000366 | 2485877.04x |

Incremental state update, our events, one `push` for each event:

| | |
|---|---:|
| New events | 10000 |
| Update latency | 9.59 µs |
| Events for each second | 1042662627 |
| State bytes | 384 |
| Scan of the history | not needed |

The same 10,000 events into the running sums (24 bytes for each event): 33.41 µs.

Point lookup, one issue of 6000 by its key:

| Method | Median ns | Speedup |
|---|---:|---:|
| DataFrame filter | 56700 | 1.00x |
| Sorted binary search | 147.0 | 385.71x |
| Hash map | 27.4 | 2072.79x |
| Direct offset (the event holds the position) | 3.4 | 16593.52x |

### Our events in SQLite. Speedup is against the same CSV row

| Architecture | Median µs | P95 µs | MiB | Speedup |
|---|---:|---:|---:|---:|
| SQLite, table as today, scan | 268703.729 | 301406.042 | 113.269531 | 0.14x |
| SQLite, table as today, covering index (kind, ts) | 52308.062 | 53505.292 | 147.367188 | 0.73x |
| SQLite, integer codes, scan | 277219.188 | 330932.958 | 147.367188 | 0.14x |
| SQLite, integer codes, covering index (kind, ts) | 58407.417 | 59410.167 | 169.785156 | 0.65x |
| SQLite, summary table kept by a trigger | 30.695 | 32.105 | 169.785156 | 1238.02x |
| SQLite, stored result table | 2.422 | 2.584 | 169.785156 | 15688.02x |
| SQLite, insert 10,000 events, summary trigger on (not a query) | 20488.583 | 22568.958 | 0.000000 | 1.85x |
| SQLite, insert 10,000 events, no trigger (not a query) | 8554.416 | 8857.875 | 0.000000 | 4.44x |
