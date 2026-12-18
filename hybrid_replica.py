"""A naive replica of the "HYBRID DATA ARCHITECTURE BENCHMARK" screenshot.

The original script is not available. This file rebuilds it from the visible
output: the row names, the sizes in the MiB column and the three sections.
What the screenshot fixes, and what is a guess, is in the README.

Run:  .venv/bin/python hybrid_replica.py [data-dir]
"""

import os
import shutil
import statistics
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl

HISTORY = 1_000_000
INCOMING = 10_000
RUNS = 30
T0 = 1_700_000_000
DAY = 86_400
# The query keeps the events from day 4 on. Days 0 to 3 can be pruned.
CUTOFF_DAY = T0 // DAY + 4
CUTOFF = CUTOFF_DAY * DAY

root = Path(sys.argv[1] if len(sys.argv) > 1 else "data/replica-py")
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)


def make(start, count):
    i = np.arange(start, start + count, dtype=np.int64)
    return pl.DataFrame({"ts": T0 + i, "category": i % 10, "value": (i * 7919) % 100_000})


history = make(0, HISTORY)
delta = make(HISTORY, INCOMING)
everything = pl.concat([history, delta])

csv_path = root / "events.csv"
parquet_path = root / "events.parquet"
ipc_path = root / "events.arrow"
history_path = root / "history.parquet"
parts = root / "parts"

everything.write_csv(csv_path)
everything.write_parquet(parquet_path, compression="zstd")
everything.write_ipc(ipc_path, compression="zstd")
history.write_parquet(history_path, compression="zstd")
for (day,), part in history.with_columns(day=pl.col("ts") // DAY).partition_by(
    "day", as_dict=True, include_key=False
).items():
    folder = parts / f"day={day}"
    folder.mkdir(parents=True)
    part.write_parquet(folder / "part.parquet", compression="zstd")

SQL = f"""
SELECT category, SUM(value) AS total
FROM events
WHERE ts >= {CUTOFF}
GROUP BY category
ORDER BY category
"""
SQL_PARTS = SQL.replace("WHERE", f"WHERE day >= {CUTOFF_DAY} AND")


def native(lf):
    return (
        lf.filter(pl.col("ts") >= CUTOFF)
        .group_by("category")
        .agg(pl.col("value").sum().alias("total"))
        .sort("category")
    )


def merge(states):
    return pl.concat(states).group_by("category").agg(pl.col("total").sum()).sort("category")


def sql(frame, query=SQL):
    return pl.SQLContext(events=frame).execute(query).collect()


history_state = native(history.lazy()).collect()
delta_state = native(delta.lazy()).collect()
materialized = {"result": merge([history_state, delta_state])}
partitioned = pl.scan_parquet(parts / "**/*.parquet", hive_partitioning=True).select(
    "ts", "category", "value", "day"
)
delta_with_day = delta.with_columns(day=pl.col("ts") // DAY).lazy()


def size(path):
    path = Path(path)
    if path.is_dir():
        return sum(f.stat().st_size for f in path.rglob("*") if f.is_file())
    return path.stat().st_size


architectures = [
    ("01 CSV + SQL", lambda: sql(pl.scan_csv(csv_path)), size(csv_path)),
    ("02 Parquet + SQL", lambda: sql(pl.scan_parquet(parquet_path)), size(parquet_path)),
    ("03 Arrow IPC + SQL", lambda: sql(pl.scan_ipc(ipc_path)), size(ipc_path)),
    ("04 RAM + SQL", lambda: sql(everything), everything.estimated_size()),
    ("05 RAM + native expressions", lambda: native(everything.lazy()).collect(), everything.estimated_size()),
    (
        "06 Parquet + hot RAM delta",
        lambda: sql(pl.concat([pl.scan_parquet(history_path), delta.lazy()])),
        size(history_path) + delta.estimated_size(),
    ),
    (
        "07 Partition pruning + Parquet",
        lambda: sql(pl.concat([partitioned, delta_with_day]), SQL_PARTS),
        size(parts) + delta.estimated_size(),
    ),
    (
        "08 Precomputed history + delta",
        lambda: merge([history_state, native(delta.lazy()).collect()]),
        history_state.estimated_size() + delta.estimated_size(),
    ),
    (
        "09 Precomputed history + summary",
        lambda: merge([history_state, delta_state]),
        history_state.estimated_size() + delta_state.estimated_size(),
    ),
    ("10 Materialized result", lambda: materialized["result"], materialized["result"].estimated_size()),
]

WIDE = 92
print("=" * WIDE)
print("HYBRID DATA ARCHITECTURE BENCHMARK")
print("=" * WIDE)
print(f"Historical events: {HISTORY:,}")
print(f"Incoming events:   {INCOMING:,}")
print(f"Total events:      {HISTORY + INCOMING:,}")
print(f"Runs per test:     {RUNS}")
print()

expected = materialized["result"]
rows = []
for name, fn, nbytes in architectures:
    assert fn().equals(expected), name
    samples = []
    for _ in range(RUNS):
        start = time.perf_counter_ns()
        fn()
        samples.append((time.perf_counter_ns() - start) / 1000)
    samples.sort()
    rows.append((name, statistics.median(samples), samples[int(RUNS * 0.95) - 1], nbytes / 2**20))
    print(f"Completed: {name}")

print()
print("=" * WIDE)
print("ARCHITECTURE PERFORMANCE")
print("=" * WIDE)
print(f"{'Architecture':38}{'Median us':>12}{'P95 us':>12}{'MiB':>12}{'Speedup':>12}")
print("-" * WIDE)
base = rows[0][1]
for name, median, p95, mib in rows:
    print(f"{name:38}{median:12.2f}{p95:12.2f}{mib:12.6f}{base / median:11.2f}x")

# ---------------------------------------------------------------- incremental update
samples = []
for _ in range(RUNS):
    start = time.perf_counter_ns()
    new_state = merge([history_state, native(delta.lazy()).collect()])
    samples.append((time.perf_counter_ns() - start) / 1000)
assert new_state.equals(expected)
update = statistics.median(samples)

print()
print("=" * WIDE)
print("INCREMENTAL STATE UPDATE")
print("=" * WIDE)
print(f"New events:        {INCOMING:,}")
print(f"Historical events: {HISTORY:,}")
print(f"Update latency:    {update:.2f} us")
print(f"Events/sec:        {INCOMING / update * 1e6:,.0f}")
print(f"State bytes:       {new_state.estimated_size()}")
print("Historical rescanning: Not required")

# ---------------------------------------------------------------- point lookup
keys = everything["ts"].to_numpy()
values = everything["value"].to_numpy()
rng = np.random.default_rng(42)
probes = [int(k) for k in rng.choice(keys, 1000)]


def scan_lookup(key):
    return everything.filter(pl.col("ts") == key)["value"][0]


def indexed_lookup(key):
    return values[np.searchsorted(keys, key)]


def direct_lookup(key):
    return values[key - T0]


def lookup_bench(name, fn):
    assert all(fn(k) == direct_lookup(k) for k in probes[:50])
    samples = []
    for _ in range(RUNS):
        start = time.perf_counter_ns()
        for key in probes:
            fn(key)
        samples.append((time.perf_counter_ns() - start) / len(probes))
    median = statistics.median(samples)
    print(f"{name:38}{median:10.0f} ns")
    return median


print()
print("=" * WIDE)
print("POINT LOOKUP OPTIMIZATION")
print("=" * WIDE)
scan = lookup_bench("DataFrame filter", scan_lookup)
indexed = lookup_bench("Sorted binary search", indexed_lookup)
direct = lookup_bench("Direct offset lookup", direct_lookup)

print()
print(f"Indexed speedup: {scan / indexed:,.2f}x")
print(f"Direct speedup:  {scan / direct:,.2f}x")

print()
print("All results verified identical.")
print(f"Benchmark files: {root}")
