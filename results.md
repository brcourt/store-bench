# Store benchmark

6000 issues, 1000000 events.

## Mode: durable

Load and size before the run: sqlite 686.59 ms / 94.4 MB, parquet 267.41 ms / 10.6 MB.

| operation | store | runs | p50 | p99 | per second | note |
|---|---|---:|---:|---:|---:|---|
| analytics: group all events by kind | sqlite | 8 | 389.81 ms | 396.72 ms | 3 |  |
| analytics: group all events by kind | parquet-only | 15 | 8.43 ms | 17.04 ms | 113 |  |
| analytics: group all events by kind | mem+log | 15 | 8.37 ms | 9.31 ms | 117 |  |
| lookup one row by key | sqlite | 200000 | 2.0 µs | 2.8 µs | 473695 |  |
| lookup one row by key | parquet-only | 3378 | 858.0 µs | 1.13 ms | 1126 |  |
| lookup one row by key | mem+log | 200000 | 42 ns | 458 ns | 7798006 |  |
| board list: first 50 ready rows | sqlite | 20000 | 13.1 µs | 15.0 µs | 75081 |  |
| board list: first 50 ready rows | parquet-only | 3292 | 900.1 µs | 1.20 ms | 1097 |  |
| board list: first 50 ready rows | mem+log | 20000 | 17.5 µs | 30.8 µs | 55326 |  |
| append one event | sqlite | 734 | 4.01 ms | 6.36 ms | 244 |  |
| append one event | parquet-only | 401 | 7.53 ms | 9.99 ms | 133 |  |
| append one event | mem+log | 757 | 3.98 ms | 7.85 ms | 252 |  |
| update one row and record its event | sqlite | 698 | 4.03 ms | 9.58 ms | 233 |  |
| update one row and record its event | parquet-only | 93 | 32.00 ms | 38.01 ms | 31 |  |
| update one row and record its event | mem+log | 710 | 4.02 ms | 6.98 ms | 237 |  |
| lease take, 4 threads on the same rows | sqlite | 1600 | 10.8 µs | 5.98 ms | 873 | one winner for each lease |
| lease take, 4 threads on the same rows | parquet-only | 100 | 638.3 µs | 839.29 ms | 117 | one winner for each lease |
| lease take, 4 threads on the same rows | mem+log | 1600 | 5.3 µs | 72.42 ms | 968 | one winner for each lease |
| lookup while a writer runs | sqlite | 1471022 | 958 ns | 3.0 µs | 735511 | 491 writes in the same time |
| lookup while a writer runs | parquet-only | 2064 | 956.2 µs | 1.31 ms | 1032 | 63 writes in the same time |
| lookup while a writer runs | mem+log | 16777215 | 42 ns | 125 ns | 9714554 | 434 writes in the same time |
| snapshot all issues to Parquet | mem+log | 20 | 20.95 ms | 25.33 ms | 47 |  |

## Mode: relaxed

Load and size before the run: sqlite 662.11 ms / 94.4 MB, parquet 266.72 ms / 10.6 MB.

| operation | store | runs | p50 | p99 | per second | note |
|---|---|---:|---:|---:|---:|---|
| analytics: group all events by kind | sqlite | 8 | 386.42 ms | 407.91 ms | 3 |  |
| analytics: group all events by kind | parquet-only | 15 | 7.64 ms | 9.11 ms | 127 |  |
| analytics: group all events by kind | mem+log | 15 | 7.58 ms | 9.03 ms | 130 |  |
| lookup one row by key | sqlite | 200000 | 2.0 µs | 4.9 µs | 455637 |  |
| lookup one row by key | parquet-only | 3410 | 855.5 µs | 1.10 ms | 1137 |  |
| lookup one row by key | mem+log | 200000 | 42 ns | 209 ns | 10014897 |  |
| board list: first 50 ready rows | sqlite | 20000 | 12.7 µs | 13.8 µs | 77712 |  |
| board list: first 50 ready rows | parquet-only | 3271 | 883.4 µs | 1.24 ms | 1090 |  |
| board list: first 50 ready rows | mem+log | 20000 | 17.0 µs | 18.4 µs | 58248 |  |
| append one event | sqlite | 20000 | 7.0 µs | 14.5 µs | 120427 |  |
| append one event | parquet-only | 987 | 2.97 ms | 4.19 ms | 329 |  |
| append one event | mem+log | 20000 | 2.0 µs | 3.1 µs | 464082 |  |
| update one row and record its event | sqlite | 20000 | 20.2 µs | 107.9 µs | 25289 |  |
| update one row and record its event | parquet-only | 135 | 21.80 ms | 25.63 ms | 45 |  |
| update one row and record its event | mem+log | 20000 | 2.4 µs | 4.4 µs | 377147 |  |
| lease take, 4 threads on the same rows | sqlite | 1600 | 3.0 µs | 21.8 µs | 64891 | one winner for each lease |
| lease take, 4 threads on the same rows | parquet-only | 100 | 649.3 µs | 599.78 ms | 162 | one winner for each lease |
| lease take, 4 threads on the same rows | mem+log | 1600 | 959 ns | 100.4 µs | 795459 | one winner for each lease |
| lookup while a writer runs | sqlite | 453924 | 2.9 µs | 15.9 µs | 226962 | 43917 writes in the same time |
| lookup while a writer runs | parquet-only | 1991 | 989.4 µs | 1.24 ms | 995 | 86 writes in the same time |
| lookup while a writer runs | mem+log | 13080110 | 42 ns | 459 ns | 6540054 | 705306 writes in the same time |
| snapshot all issues to Parquet | mem+log | 20 | 15.33 ms | 16.56 ms | 65 |  |

