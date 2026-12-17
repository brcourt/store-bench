# Store benchmark

6000 issues, 1000000 events.

## Mode: durable

Load and size before the run: sqlite 719.50 ms / 94.4 MB, parquet 302.49 ms / 10.6 MB.

| operation | store | runs | p50 | p99 | per second | note |
|---|---|---:|---:|---:|---:|---|
| analytics: group all events by kind | sqlite | 8 | 391.78 ms | 427.25 ms | 3 |  |
| analytics: group all events by kind | parquet-only | 15 | 7.44 ms | 51.11 ms | 95 |  |
| analytics: group all events by kind | mem+log | 15 | 7.31 ms | 8.16 ms | 136 |  |
| lookup one row by key | sqlite | 200000 | 2.0 µs | 3.4 µs | 460974 |  |
| lookup one row by key | parquet-only | 3300 | 875.0 µs | 1.18 ms | 1100 |  |
| lookup one row by key | mem+log | 200000 | 42 ns | 250 ns | 10088930 |  |
| board list: first 50 ready rows | sqlite | 20000 | 12.8 µs | 14.4 µs | 77078 |  |
| board list: first 50 ready rows | parquet-only | 3443 | 854.8 µs | 1.14 ms | 1147 |  |
| board list: first 50 ready rows | mem+log | 20000 | 17.0 µs | 18.4 µs | 58126 |  |
| append one event | sqlite | 830 | 3.12 ms | 7.15 ms | 276 |  |
| append one event | parquet-only | 360 | 8.11 ms | 11.16 ms | 120 |  |
| append one event | mem+log | 759 | 3.99 ms | 6.96 ms | 253 |  |
| update one row and record its event | sqlite | 662 | 4.04 ms | 12.50 ms | 221 |  |
| update one row and record its event | parquet-only | 94 | 32.00 ms | 37.20 ms | 31 |  |
| update one row and record its event | mem+log | 659 | 4.62 ms | 7.52 ms | 220 |  |
| lease take, 4 threads on the same rows | sqlite | 1600 | 9.8 µs | 6.21 ms | 878 | one winner for each lease |
| lease take, 4 threads on the same rows | parquet-only | 100 | 645.9 µs | 805.79 ms | 120 | one winner for each lease |
| lease take, 4 threads on the same rows | mem+log | 1600 | 3.8 µs | 124.24 ms | 869 | one winner for each lease |
| lookup while a writer runs | sqlite | 1388673 | 1.0 µs | 3.6 µs | 694336 | 488 writes in the same time |
| lookup while a writer runs | parquet-only | 2185 | 915.5 µs | 1.08 ms | 1092 | 65 writes in the same time |
| lookup while a writer runs | mem+log | 16777215 | 42 ns | 166 ns | 10222890 | 386 writes in the same time |
| snapshot all issues to Parquet | mem+log | 20 | 21.79 ms | 22.98 ms | 46 |  |

## Mode: relaxed

Load and size before the run: sqlite 678.60 ms / 94.4 MB, parquet 248.59 ms / 10.6 MB.

| operation | store | runs | p50 | p99 | per second | note |
|---|---|---:|---:|---:|---:|---|
| analytics: group all events by kind | sqlite | 9 | 366.82 ms | 399.67 ms | 3 |  |
| analytics: group all events by kind | parquet-only | 15 | 7.42 ms | 9.20 ms | 132 |  |
| analytics: group all events by kind | mem+log | 15 | 7.34 ms | 7.92 ms | 135 |  |
| lookup one row by key | sqlite | 200000 | 2.0 µs | 2.5 µs | 482605 |  |
| lookup one row by key | parquet-only | 3348 | 867.5 µs | 1.16 ms | 1116 |  |
| lookup one row by key | mem+log | 200000 | 42 ns | 250 ns | 10157376 |  |
| board list: first 50 ready rows | sqlite | 20000 | 12.6 µs | 13.5 µs | 78431 |  |
| board list: first 50 ready rows | parquet-only | 3520 | 836.0 µs | 1.09 ms | 1173 |  |
| board list: first 50 ready rows | mem+log | 20000 | 17.0 µs | 22.3 µs | 57781 |  |
| append one event | sqlite | 20000 | 7.0 µs | 19.0 µs | 113692 |  |
| append one event | parquet-only | 884 | 3.41 ms | 4.87 ms | 295 |  |
| append one event | mem+log | 20000 | 2.1 µs | 4.4 µs | 443017 |  |
| update one row and record its event | sqlite | 20000 | 20.0 µs | 104.1 µs | 24750 |  |
| update one row and record its event | parquet-only | 133 | 22.57 ms | 28.37 ms | 44 |  |
| update one row and record its event | mem+log | 20000 | 2.2 µs | 5.3 µs | 408353 |  |
| lease take, 4 threads on the same rows | sqlite | 1600 | 3.0 µs | 26.4 µs | 62149 | one winner for each lease |
| lease take, 4 threads on the same rows | parquet-only | 100 | 606.5 µs | 587.27 ms | 163 | one winner for each lease |
| lease take, 4 threads on the same rows | mem+log | 1600 | 958 ns | 98.3 µs | 650109 | one winner for each lease |
| lookup while a writer runs | sqlite | 576450 | 2.7 µs | 14.6 µs | 288225 | 43184 writes in the same time |
| lookup while a writer runs | parquet-only | 2127 | 933.8 µs | 1.11 ms | 1063 | 88 writes in the same time |
| lookup while a writer runs | mem+log | 15407068 | 42 ns | 417 ns | 7703533 | 723129 writes in the same time |
| snapshot all issues to Parquet | mem+log | 20 | 15.35 ms | 21.14 ms | 63 |  |

