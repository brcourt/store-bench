# SQLite and Parquet: why the two benchmarks disagree

This repository holds two benchmarks that compare SQLite with Parquet and Polars.

| Benchmark | File | What it says |
|---|---|---|
| Python script | `py-polars-example.py` | Parquet is 50 to 65 times faster than SQLite. |
| Rust benchmark | `src/main.rs` | Parquet as the only store is 400 to 1,000 times slower than SQLite on single-row work. State in memory with a commit log, with Parquet behind it, is as fast as SQLite or faster on all operations but one. |

Both results are correct. The two benchmarks measure different work. The
Python script measures bulk work: write a full table, read a full table. The
Rust benchmark measures the work an application store does all day: find one
row, change one row, list a few rows, and do these while another thread
writes. Parquet is good at the first kind of work and poor at the second.

All numbers below come from the same Mac (Apple silicon, macOS 26.5), on
2026-12-17.

## What each benchmark measures

### The Python script

The script has two parts.

1. **Tables from real databases.** It looks for SQLite files below
   `~/Downloads` and copies up to 10 tables to Arrow IPC, Parquet and a new
   SQLite file. For each table it times a full write, a full read, three
   aggregate queries and 1,000,000 random lookups. On this machine it found no
   SQLite files, so this part did not run.
2. **A bulk test.** It writes and reads a table of 1,000,000 rows with three
   integer columns in each format.

### The Rust benchmark

The benchmark loads 6,000 issues and 1,000,000 events into three stores and
runs the same operations on each.

| Store | How it works |
|---|---|
| `sqlite` | One SQLite file in WAL mode. Each thread has its own connection. |
| `parquet-only` | Parquet files are the only state. A read scans a file. A write makes a full new file. |
| `mem+log` | State is in memory. Each write goes to a commit log first. Parquet holds snapshots and the events for analysis. |

It runs each operation in two modes. In `durable` mode a write is on the disk
before it returns. In `relaxed` mode the operating system decides when to
flush.

## The results side by side

### Python script, bulk test

| Operation, 1,000,000 rows | SQLite | Parquet | Arrow IPC |
|---|---:|---:|---:|
| Write the table | 515 ms | 7.7 ms | 13.5 ms |
| Read the table | 401 ms | 7.6 ms | 0.3 ms |
| Size on disk | 15.9 MB | 1.1 MB | 24.0 MB |

Parquet against SQLite: 67 times faster to write, 53 times faster to read,
15 times smaller.

### Rust benchmark

Median latency, second run. The first run agrees to within about 15%.

| Operation | sqlite | parquet-only | mem+log |
|---|---:|---:|---:|
| Look up one row by key | 2.0 µs | 875 µs | 42 ns |
| Board list: first 50 ready rows, in order | 12.8 µs | 855 µs | 17.0 µs |
| Append one event, durable | 3.1 ms | 8.1 ms | 4.0 ms |
| Update one row and record its event, durable | 4.0 ms | 32 ms | 4.6 ms |
| Update one row and record its event, relaxed | 20 µs | 22.6 ms | 2.2 µs |
| Look up one row while a writer runs | 1.0 µs | 916 µs | 42 ns |
| Group 1,000,000 events by kind | 392 ms | 7.4 ms | 7.3 ms |
| Load 1,000,000 events | 687 ms | 267 ms | — |
| Size on disk | 94.4 MB | 10.6 MB | — |

Parquet-only against SQLite: about 440 times slower to find a row, 67 times
slower to list the board, 8 times slower for a durable update, about 1,100
times slower for a relaxed update, and 53 times faster for the aggregate
query.

The full tables are in `results.md` and `results-2.md`.

## Why the results are different

### 1. The operations are different

This is the main cause.

A Parquet file stores each column together, compressed, and cannot change
after it is written. That design makes a full scan of one column very fast. It
also means:

- **To find one row, a reader scans.** There is no index on a key. SQLite
  walks a B-tree and touches a few pages.
- **To change one row, a writer makes the full file again.** SQLite changes
  one page and appends to its log.

The Python script's bulk test only writes and reads full tables, which is the
one case with no penalty for either point. The Rust benchmark measures the
single-row cases.

The cost of the Parquet single-row operations also grows with the table. The
numbers above are for 6,000 issues. A larger table makes each lookup and each
update slower in proportion.

### 2. The Python script counts Python's cost as SQLite's cost

In the Python read test, `fetchall()` makes 1,000,000 tuples and 3,000,000
integer objects. Polars fills its own buffers and makes no Python objects. In
the write test, SQLite converts each Python tuple, one row at a time, while
Polars writes a table that is already in columnar memory. Most of the 401 ms
and the 515 ms is the Python interpreter.

Rust shows the size of this effect. The Rust benchmark also loads 1,000,000
rows into each store. There, Parquet is 2.6 times faster than SQLite, not 67
times. The two loads use different data, so the comparison is approximate, but
the difference between 67 and 2.6 is mostly Python overhead.

The Arrow IPC read, at 0.3 ms, is not a read. Polars maps the file into
memory and returns before it touches the data.

### 3. The Python data is ideal for Parquet

The bulk table holds a sequence (`0, 1, 2, …`) and two repeating patterns
(`i % 1000`, `i % 100`). Parquet encodes such columns in almost no space,
which gives 1.1 MB for 1,000,000 rows. Less data on disk also means less time
to write and to read it.

The Rust data has identifiers, names and text of the kind a board holds.
Parquet is still 9 times smaller than SQLite there, but not 15 times, and a
real board with long issue bodies will compress less than that.

### 4. The Python random-access test compares two different things

This part did not run here, but it will run on a machine that has SQLite
files below `~/Downloads`.

The Polars side reads position `i` of a column that is already in memory.
That is an array offset. The SQLite side runs a SQL statement that finds a row
by key. These are not the same operation. An application looks up rows by key,
such as an issue id. In Polars, a lookup by key is a filter over the column,
or a hash index that the application must build and keep current.

The Rust benchmark measures a lookup by key in all three stores. A Parquet
scan takes 875 µs. A hash map in memory takes 42 ns. SQLite takes 2.0 µs.

### 5. The Python script leaves out the hard parts

The Python script does not measure these, and each one matters for a store
that an application writes to.

- **Durability.** The Python Parquet writes are not flushed to disk. SQLite
  commits through its journal. When each write must reach the disk, the flush
  takes about 4 ms on this Mac and is almost the full cost. SQLite and a
  commit log then take the same time.
- **Check, then write.** A lease must go to exactly one of several callers.
  SQLite does this in one transaction. Parquet has no transactions, so the
  Rust benchmark puts one lock around all writers.
- **Reads during a write.** See the next section.
- **SQLite's aggregate speed.** The Python analytics tests compare Polars in
  memory, Arrow IPC and Parquet. SQLite is not in that comparison.

## A failure the Python script cannot show

The first Rust run stopped with this error from Polars:

```
parquet: File out of specification: Invalid thrift: protocol error
```

A reader was scanning `issues.parquet` while a writer replaced it. The writer
used the safe pattern: write a new file, then rename it over the old one. The
rename is atomic. The likely cause is that Polars opens the file by path more
than once in one scan, so the reader got the footer of one version and the
data of the next.

The benchmark now gives each write a new file name, and a counter says which
file is current. The error did not occur in the two runs after that change.
This supports the explanation but does not prove it.

For a design, the point is this: to replace a Parquet file under one name is
not safe while other threads read it. A store built on Parquet files needs a
new file for each version and a manifest that names the current one. Delta
Lake and Iceberg work this way.

## Where the two benchmarks agree

Parquet with Polars is much faster than SQLite for a query that reads many
rows of a few columns. The Rust aggregate over 1,000,000 events takes 7.4 ms
from Parquet and 392 ms from SQLite. Parquet files are also much smaller.

One caution on that number: Polars used all processor cores, and SQLite used
one.

## SQLite against memory with a commit log

Most of this file compares SQLite with Parquet as the only store, because
that is the design the Python script suggests. The `mem+log` store is the
stronger Parquet design, and its comparison with SQLite is different.

| Operation | sqlite | mem+log | Result |
|---|---:|---:|---|
| Look up one row by key | 2.0 µs | 42 ns | mem+log 48 times faster |
| Look up one row while a writer runs | 1.0 µs | 42 ns | mem+log 24 times faster |
| Board list: first 50 ready rows | 12.8 µs | 17.0 µs | sqlite 1.3 times faster |
| Append one event, durable | 3.1 ms | 4.0 ms | equal: the disk flush is the cost |
| Update one row and its event, durable | 4.0 ms | 4.6 ms | equal: the disk flush is the cost |
| Append one event, relaxed | 7.0 µs | 2.1 µs | mem+log 3 times faster |
| Update one row and its event, relaxed | 20 µs | 2.2 µs | mem+log 9 times faster |
| Group 1,000,000 events by kind | 392 ms | 7.3 ms | mem+log 53 times faster |

On speed, `mem+log` is equal to SQLite or faster on each operation except the
board list, and an ordered index in memory would change that one too.

The benchmark does not show the cost of that speed, because the `mem+log`
store here is not complete. It has no part that SQLite gives for free:

- **Recovery.** It does not replay the log after a crash or load its state at
  start. Start time grows with the data.
- **Flush and compaction.** New events stay in memory. The analysis query
  does not see them until a flush writes them to a Parquet segment.
- **Memory.** All state is in memory, issue bodies included.
- **More than one process.** Only one process can own the state. Two
  processes can open one SQLite file.
- **Queries.** Each query here is written by hand. SQLite gives indexes, SQL
  for a query nobody planned, text search and triggers.
- **Proof of correctness.** A store that an application trusts with its data
  needs crash tests. SQLite has them.

So the question between these two is not which is faster. It is whether the
speed is worth a store that the project must write and maintain.

## What this means for a data layer

- **Parquet as the only store** does not fit an application that reads and
  writes single rows. Each such operation costs a scan or a full file.
- **State in memory with a commit log**, with Parquet for snapshots and
  history, is fast. It is 48 times faster than SQLite for a lookup and 9 times
  faster for a relaxed update. But SQLite already does these in 2 µs and
  20 µs, and a durable write takes about 4 ms in both. This design also means
  that the project writes and maintains its own database.
- **SQLite for state, Parquet for events and analysis** keeps the fast
  single-row path and gets the large gain on analysis, which is where the gain
  is.

## Limits of these numbers

- The Rust data is synthetic. It is not a copy of a real board.
- All runs are on one Mac. A durable flush is slow on macOS. On Linux, durable
  writes will be faster for SQLite and for the commit log.
- The `mem+log` board list is a plain scan and sort. An ordered index would
  make it faster than SQLite's.
- The `mem+log` store does not replay its log after a restart, and it does
  not flush events to Parquet segments. A real store needs both.
- The Python numbers are from one run of the script's bulk test.

## How to run them

The Rust benchmark:

```sh
cargo build --release
./target/release/store-bench 6000 1000000 data > results.md
```

The arguments are the number of issues, the number of events and the data
folder. One run takes a few minutes and writes about 500 MB below `data/`.

The Python script:

```sh
sh py-polars-example.py
```

The script installs `polars` and `pyarrow` with pip, reads SQLite files below
`~/Downloads`, and writes its files to `~/Downloads/columnar_benchmark`. The
numbers in this file came from the same Python code, run in a separate
virtual environment so that nothing was installed for the system Python.
