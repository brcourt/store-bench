# SQLite and Parquet: why the two benchmarks disagree

This repository holds two benchmarks that compare SQLite with Parquet and Polars.

| Benchmark | File | What it says |
|---|---|---|
| Python script | `py-polars-example.py` | Parquet is 50 to 65 times faster than SQLite. |
| Rust benchmark | `src/main.rs` | Parquet as the only store is 400 to 1,000 times slower than SQLite on single-row work. State in memory with a commit log, with Parquet behind it, is as fast as SQLite or faster on all operations but one. |

A third benchmark, the hybrid ladder, came later and has its own section
below. The recommendation for a data layer is near the end of this file.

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

## The hybrid ladder

A third benchmark came later, from a screenshot of a script that is not
available. It answers one aggregate query ten ways, from "parse a CSV file" to
"return the stored result", and gives each way a speedup against the CSV row.
It has no SQLite in it.

| File | What it is |
|---|---|
| `hybrid_replica.py` | A plain Python copy of the script, made from the screenshot's output |
| `src/bin/hybrid/` | The same ladder in Rust, on the screenshot's data and on our events. `fast.rs` holds the layouts and loops, `pq.rs` the Parquet reader, `sqlite.rs` the SQLite rows |
| `results-hybrid-naive.md` | Screenshot, Python and Rust side by side, before any optimization |
| `results-hybrid.md` | The full output of the last Rust run |

The screenshot is real. The Python copy gives the same order and almost the
same ratios (Parquet 2.78x against 2.77x, stored state plus summary 44x
against 35x), and the same byte counts.

The second step took the screenshot's speedups as a goal for our events.
Median time for the query "tokens, cost and count for each kind, since a
time", over 1,010,000 events. Speedup is against CSV + SQL on our events,
38.0 ms. "Best" is on all cores where a row has both forms.

| Rung | Screenshot | Our events, plain Polars | Our events, best | How |
|---|---:|---:|---:|---|
| 02 Parquet | 2.77x | 3.37x | 79x | Rows by partition and kind, no compression, own reader in place of Polars |
| 03 Arrow IPC or a column file | 3.07x | 1.45x | 81x | One file of raw columns, mapped in the call |
| 04 RAM + SQL | 9.81x | 6.49x | 405x | SQL text parsed in the call, answered from the clustered arrays |
| 05 RAM, no SQL | 10.91x | 6.50x | 757x | Rows in order of kind inside each partition, 16-bit numbers, plain sums |
| 06 File + new rows in RAM | 2.88x | 3.24x | 123x | Mapped clustered file + loop over the new rows |
| 07 Partition pruning | 3.89x | 3.18x | 126x | Mapped clustered file: 4 of 13 partitions are never read |
| 08 Stored state + new rows | 9.73x | 46x | 5,130x | 384-byte state + loop over 10,000 rows: 7.4 µs |
| 09 Stored state + stored summary | 34.73x | 103x | 582,302x | Add two 384-byte states: 65 ns |
| 09, for any time window | no such row | no such row | 54,877x | Running sums for each kind: 0.69 µs |
| 10 Stored result | 33,452x | 367,245x | 2,485,877x | Copy 12 lines: 15 ns |

Each rung passes the screenshot by a large factor. Notes on the table:

- Rungs 03, 06 and 07 open and map the file inside the timed call. That costs
  about 200 µs. A store keeps its files mapped, and then rung 07 is 730x
  (52 µs), the same as the arrays in RAM.
- Polars alone, with typed columns, gets 13x on Parquet and 21x in RAM. Its
  SQL layer gets 9.1x: it adds null checks to each sum that cost 2 ms. The
  rest of each factor comes from code in `src/bin/hybrid/fast.rs` and `pq.rs`.
- The SQL front end of rung 04 knows one query shape. It gives any other
  query back, and a full store would send that one to a general engine.
- The 16-bit numbers of rung 05 halve the bytes to read: 59 µs on one core
  against 122 µs with 32-bit numbers. They fit this data (tokens below
  20,000, cost below 50,000). A store must pick the width when it writes.
- The rows on all cores change by 30% from run to run, because most of the
  time is the wake-up of the threads. The rows on one thread change by 5%.
- The running sums hold 24 bytes for each event and answer each window with
  two lookups for each kind. To add 10,000 events to them takes 33 µs.

SQLite on the same query and the same scale:

| SQLite design | Median | Speedup against CSV |
|---|---:|---:|
| Table as today, scan | 269 ms | 0.14x |
| Covering index on (kind, ts, tokens, cost) | 52.3 ms | 0.73x |
| Summary table for each partition and kind, kept by a trigger | 31 µs | 1,238x |
| Stored result table | 2.4 µs | 15,688x |

What the numbers mean:

- **The big factors come from what is stored, not from the file format.** A
  stored state makes the query independent of the history. SQLite gets the
  same kind of gain from a summary table: 269 ms to 31 µs.
- **For a scan, the layout matters more than the engine.** The same events as
  strings in Polars take 5.6 ms. As typed columns in Polars, 1.8 ms. As
  arrays with a hand-made loop, 0.52 ms on one core. With the rows of each
  kind together, 0.12 ms on one core, and 0.06 ms with 16-bit numbers.
- **Parquet is not slow. The engine call is.** Polars needs 2.9 ms for the
  typed Parquet file. A reader that prunes row groups from the footer and
  decodes three columns needs 0.48 ms for the same answer.
- **Small inputs show the fixed cost of Polars.** Plain Polars needs 0.79 ms
  to fold 10,000 new events into a state. A loop needs 9.5 µs, which is
  1,000 million events for each second.
- **The top speedups are not query speed.** Rung 10 is the time to copy an
  answer made before. To keep that answer right costs a write on each event:
  about 1 ns in memory, and about 1.2 µs more for each insert in SQLite with
  the trigger (20.5 ms against 8.6 ms for 10,000 inserts).
- **A scan in SQLite stays slow.** The best index gives 52 ms, 430 times the
  clustered scan on one core. SQLite reads rows one at a time through its B-tree.

Limits: the stored state answers one query shape and one cutoff; the running
sums answer one query shape for any window. The clustered layout gives
up time order inside a partition. The fast rows have no durability, no
concurrent writer and no recovery, as the `mem+log` store above. All of it is
one Mac and synthetic data.

To run:

```sh
RUSTC_BOOTSTRAP=1 cargo build --release --bin hybrid
./target/release/hybrid > results-hybrid.md
.venv/bin/python hybrid_replica.py
```

`RUSTC_BOOTSTRAP=1` lets a stable compiler build the `simd` feature of
Polars. Without that feature the CSV row is 3 times slower than Python's.

## What this means for a data layer

The question behind this repository: should an application keep its data in
Parquet and Arrow in place of SQLite?

### The application

The answer depends on the application, so these are the facts used here. They
come from a read of its code and its design documents, not from a
measurement of its queries.

| Fact | Value |
|---|---|
| Processes that open the data | One. A long-running process owns it, and each other program goes through the API of that process |
| Writers | One thread. Each change to a row and the event that records it are one unit |
| Data model | About 130 tables. Most rows change in place; the event log and some history tables only grow |
| Changes to the model | 141 schema versions so far, and more to come |
| Size | About 200 MB and 280,000 events in the copy at hand |
| Rules on the data | Unique keys, links between tables, allowed values, tables that refuse a change |
| Conditional writes | A lease goes to one caller only. A status changes only from an expected status |
| Queries | Lookup by key, ordered lists, text search, walks of a dependency graph, time windows over events |
| Its own rule for reads | A first read must not scan or fold the event log |
| Slowest reads on record | 0.17 to 0.32 s, and reads of the full data that held up writes for seconds |
| Planned | A copy of the data in a server SQL database, kept in sync |

### What the three benchmarks say

- **Parquet as the only store does not fit.** To find one row is 400 times
  slower than SQLite, a relaxed update is 1,100 times slower, and a file
  replaced under a reader broke the reader. The hybrid ladder does not change
  this.
- **For a scan, Parquet and Arrow win by a large factor.** The best SQLite
  scan of 700,000 events is 52 ms. Parquet with its own reader is 0.48 ms.
  Arrays in memory are 0.06 to 0.12 ms.
- **That factor needs code for each query.** Plain Polars on the events as
  stored today is 3 to 6 times faster than CSV, not hundreds. The rest came
  from a layout, a reader and a SQL front end made for one query shape.
- **The largest factors do not come from a file format.** A stored state
  makes the query independent of the history. SQLite gets the same kind of
  gain from a summary table that a trigger keeps current: 269 ms to 31 µs.
- **State in memory with a commit log is faster than SQLite on each
  operation but one.** A lookup is 48 times faster and a relaxed update 9
  times. A durable write is equal, because the disk flush is the cost.

### Two designs that can work

Parquet as the only store is out. Two designs are left.

| | SQLite as the record | State in memory, commit log, Parquet snapshots |
|---|---|---|
| Lookup by key | 2 µs | 42 ns |
| Update, relaxed | 20 µs | 2.2 µs |
| Update, durable | 4 ms | 4.6 ms |
| Aggregate over 1,000,000 events | 52 ms with the best index; 31 µs from a summary table | 0.06 to 0.5 ms as a scan; under 1 µs from a stored state |
| Units of change, conditional writes | Given: transactions | Code under the one writer. Simple with one process |
| Rules on the data | Given: constraints and triggers | Code in the write path |
| Text search, graph walks, a query nobody planned | Given: SQL and its indexes | Code for each. Polars or DuckDB over the snapshots gives SQL for reads |
| Crash recovery | Given, and tested for 20 years | The project writes it, tests it and keeps it right |
| A change to the model | A migration | A new snapshot version and code to read the old one |
| A copy in a server SQL database | The same statements, almost | A mapping to write and keep |
| Memory | Pages on demand | All state, all the time |

An earlier form of this file gave the needs of the application as a list of
SQL features: transactions, constraints, triggers. That argument was
circular. The application uses those features because it was built on SQL. A
design made for Parquet and Arrow from the start would give the same
guarantees in other ways, and with one process and one writer that is not
hard. The table above is the comparison without that error.

The name of the second design needs care. It is not a Parquet or Arrow data
layer. A Parquet file cannot change, and an Arrow array is not made for a
change to one row. The live state would be ordinary structures in memory.
Parquet would be the format of snapshots and of old events. The design is a
database that the project writes.

### Recommendation

**Keep SQLite as the record. Use Parquet for old events, and stored state for
each query that would scan.**

1. **The second design can work for this application.** One process, one
   writer and 200 MB of data fit it well. This is a change from the first
   form of this recommendation.
2. **Its gain is speed that the application does not show a need for.** A
   durable write costs the same disk flush in both designs. Single-row reads
   take microseconds in both. The slow reads on record are scans, and a
   stored state removes a scan in both designs.
3. **Its cost does not end.** The cost of the change is not counted here. The
   cost that stays is crash recovery, a torn write, the replay of the log and
   the match of snapshot and log, each to get right and to keep right, and
   code for each new query.
4. **Old events fit Parquet.** The event log only grows and already has a
   floor below which events can leave the live store. Below that floor, a
   Parquet file is 9 times smaller and serves analysis without a read of the
   live data. It can be made again from SQLite at any time.
5. **A scan gets a stored state, not a faster scan.** A summary table kept
   in the same unit as the write, or a small state in the memory of the
   owning process, answers in microseconds and meets the rule that no first
   read scans the log.

Two results would change the recommendation to the second design:

- a measurement that shows the time of the application in reads from the
  store, of a kind that a stored state cannot remove;
- a need for heavy analysis over live data, not over old events.

## Limits of these numbers

- The Rust data is synthetic. It is not a copy of a real board.
- The facts about the application come from its code and documents. Its
  queries were not timed, and its live data was not read.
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
