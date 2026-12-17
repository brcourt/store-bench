python3 -m pip install -q --upgrade polars pyarrow

python3 <<'EOF'
import os
import sqlite3
import time
import hashlib
import statistics
import random
import gc
import platform
import csv
from pathlib import Path

import polars as pl

ROOT = Path("~/Downloads").expanduser()
OUTPUT = ROOT / "columnar_benchmark"

OPERATIONS = 1_000_000
MAX_ROWS = 1_000_000
MAX_TABLES = 10
BATCH_SIZE = 10_000
REPEATS = 3
SEED = 42

OUTPUT.mkdir(parents=True, exist_ok=True)


def timed(fn, repeats=REPEATS):
    samples = []

    for _ in range(repeats):
        gc.collect()
        start = time.perf_counter()
        fn()
        samples.append(time.perf_counter() - start)

    return statistics.median(samples)


def mb(value):
    return value / 1_000_000


def quoted(name):
    return '"' + name.replace('"', '""') + '"'


def find_dbs():
    found = []

    extensions = {
        ".db",
        ".sqlite",
        ".sqlite3",
        ".db3"
    }

    signature = bytes.fromhex(
        "53514c69746520666f726d6174203300"
    )

    for directory, dirs, files in os.walk(ROOT):
        dirs[:] = [
            d for d in dirs
            if Path(directory, d) != OUTPUT
        ]

        for name in files:
            path = Path(directory) / name

            if path.suffix.lower() not in extensions:
                continue

            try:
                with path.open("rb") as f:
                    if f.read(16) == signature:
                        found.append(path)

            except OSError:
                pass

    return sorted(found)


def load_table(conn, table):
    cursor = conn.execute(
        f"SELECT * FROM {quoted(table)} LIMIT {MAX_ROWS}"
    )

    names = [
        item[0]
        for item in cursor.description
    ]

    rows = cursor.fetchall()

    return names, rows


def make_dataframe(names, rows):
    return pl.DataFrame(
        rows,
        schema=names,
        orient="row",
        infer_schema_length=None
    )


def create_sqlite_copy(path, names, rows):
    if path.exists():
        path.unlink()

    conn = sqlite3.connect(path)

    try:
        columns = ", ".join(
            quoted(name) + " BLOB"
            for name in names
        )

        conn.execute(
            f"CREATE TABLE benchmark "
            f"(benchmark_id INTEGER PRIMARY KEY, {columns})"
        )

        placeholders = ", ".join(
            "?" for _ in names
        )

        query = (
            "INSERT INTO benchmark VALUES "
            f"(NULL, {placeholders})"
        )

        for offset in range(0, len(rows), BATCH_SIZE):
            batch = rows[offset:offset + BATCH_SIZE]

            conn.executemany(query, batch)

        conn.commit()

    finally:
        conn.close()


def sqlite_full_read(path):
    conn = sqlite3.connect(path)

    try:
        return conn.execute(
            "SELECT * FROM benchmark"
        ).fetchall()

    finally:
        conn.close()


def benchmark_random_access(df, sqlite_path):
    print()
    print("=" * 80)
    print("1,000,000 RANDOM ACCESS OPERATIONS")
    print("=" * 80)

    rng = random.Random(SEED)

    indices = [
        rng.randrange(df.height)
        for _ in range(OPERATIONS)
    ]

    column = df.get_columns()[0]

    def polars_lookup():
        checksum = 0

        for index in indices:
            value = column[index]
            checksum += value is not None

        return checksum

    conn = sqlite3.connect(sqlite_path)

    conn.execute(
        "PRAGMA cache_size=-65536"
    )

    query = (
        "SELECT benchmark_id "
        "FROM benchmark "
        "WHERE benchmark_id=?"
    )

    def sqlite_lookup():
        checksum = 0

        for index in indices:
            result = conn.execute(
                query,
                (index + 1,)
            ).fetchone()

            checksum += result is not None

        return checksum

    polars_time = timed(
        polars_lookup,
        repeats=1
    )

    sqlite_time = timed(
        sqlite_lookup,
        repeats=1
    )

    conn.close()

    print()
    print(
        f"{'Polars RAM':25}"
        f"{polars_time:12.3f} sec"
        f"{OPERATIONS / polars_time:15,.0f} ops/sec"
    )

    print(
        f"{'SQLite indexed':25}"
        f"{sqlite_time:12.3f} sec"
        f"{OPERATIONS / sqlite_time:15,.0f} ops/sec"
    )

    print()
    print("Random-access speedup")

    print(
        f"Polars / SQLite: "
        f"{sqlite_time / polars_time:.2f}x"
    )

    return {
        "polars_random_seconds": polars_time,
        "sqlite_random_seconds": sqlite_time
    }


def benchmark_analytics(df, ipc_path, parquet_path):
    print()
    print("=" * 80)
    print("ANALYTICAL QUERY BENCHMARK")
    print("=" * 80)

    numeric = [
        name
        for name, dtype in df.schema.items()
        if dtype.is_numeric()
    ]

    if not numeric:
        print("No numeric columns.")
        return {}

    column = numeric[0]

    print("Numeric column:", column)
    print()

    tests = {
        "RAM sum": lambda: df.select(
            pl.col(column).sum()
        ),

        "IPC sum": lambda: pl.read_ipc(
            ipc_path
        ).select(
            pl.col(column).sum()
        ),

        "Parquet sum": lambda: pl.scan_parquet(
            parquet_path
        ).select(
            pl.col(column).sum()
        ).collect(),

        "RAM mean": lambda: df.select(
            pl.col(column).mean()
        ),

        "IPC mean": lambda: pl.read_ipc(
            ipc_path
        ).select(
            pl.col(column).mean()
        ),

        "Parquet mean": lambda: pl.scan_parquet(
            parquet_path
        ).select(
            pl.col(column).mean()
        ).collect(),

        "RAM filter": lambda: df.filter(
            pl.col(column) > 0
        ),

        "IPC filter": lambda: pl.read_ipc(
            ipc_path
        ).filter(
            pl.col(column) > 0
        ),

        "Parquet filter": lambda: pl.scan_parquet(
            parquet_path
        ).filter(
            pl.col(column) > 0
        ).collect()
    }

    results = {}

    for name, fn in tests.items():
        try:
            elapsed = timed(fn)

            results[name] = elapsed

            print(
                f"{name:25}"
                f"{elapsed * 1000:12.3f} ms"
            )

        except Exception as error:
            print(name, "ERROR:", error)

    return results


def benchmark_bulk_writes():
    print()
    print("=" * 80)
    print("1,000,000 ROW BULK WRITE BENCHMARK")
    print("=" * 80)

    count = OPERATIONS

    ids = list(range(count))
    values = [i % 1000 for i in range(count)]
    categories = [i % 100 for i in range(count)]

    df = pl.DataFrame({
        "id": ids,
        "value": values,
        "category": categories
    })

    ipc_path = OUTPUT / "bulk.arrow"
    parquet_path = OUTPUT / "bulk.parquet"
    sqlite_path = OUTPUT / "bulk.db"

    print()
    print("Writing 1,000,000 rows...")
    print()

    ipc_time = timed(
        lambda: df.write_ipc(ipc_path)
    )

    parquet_time = timed(
        lambda: df.write_parquet(
            parquet_path,
            compression="zstd"
        )
    )

    rows = list(
        zip(ids, values, categories)
    )

    def write_sqlite():
        if sqlite_path.exists():
            sqlite_path.unlink()

        conn = sqlite3.connect(sqlite_path)

        conn.execute(
            "CREATE TABLE benchmark "
            "(id INTEGER, value INTEGER, category INTEGER)"
        )

        for offset in range(0, count, BATCH_SIZE):
            conn.executemany(
                "INSERT INTO benchmark VALUES (?, ?, ?)",
                rows[offset:offset + BATCH_SIZE]
            )

        conn.commit()
        conn.close()

    sqlite_time = timed(write_sqlite)

    print("WRITE THROUGHPUT")
    print()

    for name, elapsed in [
        ("Arrow IPC", ipc_time),
        ("Parquet", parquet_time),
        ("SQLite", sqlite_time)
    ]:
        print(
            f"{name:25}"
            f"{elapsed:12.3f} sec"
            f"{count / elapsed:15,.0f} rows/sec"
        )

    print()
    print("STORAGE")
    print()

    for name, path in [
        ("Arrow IPC", ipc_path),
        ("Parquet", parquet_path),
        ("SQLite", sqlite_path)
    ]:
        print(
            f"{name:25}"
            f"{mb(path.stat().st_size):12.2f} MB"
        )

    print()
    print("WRITE SPEEDUP vs SQLITE")

    print(
        f"IPC:     {sqlite_time / ipc_time:.2f}x"
    )

    print(
        f"Parquet: {sqlite_time / parquet_time:.2f}x"
    )

    print()
    print("=" * 80)
    print("1,000,000 ROW FULL READ BENCHMARK")
    print("=" * 80)

    read_tests = {
        "Arrow IPC": lambda: pl.read_ipc(ipc_path),

        "Parquet": lambda: pl.read_parquet(parquet_path),

        "SQLite": lambda: sqlite_full_read(sqlite_path)
    }

    read_results = {}

    for name, fn in read_tests.items():
        elapsed = timed(fn)

        read_results[name] = elapsed

        print(
            f"{name:25}"
            f"{elapsed:12.3f} sec"
            f"{count / elapsed:15,.0f} rows/sec"
        )

    print()
    print("READ SPEEDUP vs SQLITE")

    print(
        f"IPC: "
        f"{read_results['SQLite'] / read_results['Arrow IPC']:.2f}x"
    )

    print(
        f"Parquet: "
        f"{read_results['SQLite'] / read_results['Parquet']:.2f}x"
    )

    return {
        "ipc_write": ipc_time,
        "parquet_write": parquet_time,
        "sqlite_write": sqlite_time,
        "ipc_read": read_results["Arrow IPC"],
        "parquet_read": read_results["Parquet"],
        "sqlite_read": read_results["SQLite"]
    }


def main():
    print()
    print("=" * 80)
    print("SQLITE vs POLARS vs ARROW IPC vs PARQUET")
    print("=" * 80)

    print("Python:", platform.python_version())
    print("Polars:", pl.__version__)
    print("System:", platform.platform())
    print("CPU:", platform.processor())
    print("Operations:", f"{OPERATIONS:,}")
    print("Max rows per table:", f"{MAX_ROWS:,}")
    print("Output:", OUTPUT)
    print()

    databases = find_dbs()

    print("SQLite databases found:", len(databases))

    results = []
    processed = 0

    for db_path in databases:
        if processed >= MAX_TABLES:
            break

        print()
        print("DATABASE:", db_path)

        try:
            conn = sqlite3.connect(
                db_path.as_uri() + "?mode=ro",
                uri=True
            )

            tables = [
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master "
                    "WHERE type='table' "
                    "AND name NOT LIKE 'sqlite_%'"
                )
            ]

            for table in tables:
                if processed >= MAX_TABLES:
                    break

                try:
                    names, rows = load_table(
                        conn,
                        table
                    )

                    if not names or not rows:
                        continue

                    df = make_dataframe(
                        names,
                        rows
                    )

                    identifier = hashlib.sha256(
                        (str(db_path) + table).encode()
                    ).hexdigest()[:12]

                    base = OUTPUT / identifier

                    ipc_path = base.with_suffix(".arrow")
                    parquet_path = base.with_suffix(".parquet")
                    sqlite_path = base.with_suffix(".db")

                    print()
                    print("-" * 80)
                    print("TABLE:", table)
                    print("ROWS:", f"{len(rows):,}")
                    print("-" * 80)

                    dataframe_write = timed(
                        lambda: make_dataframe(names, rows)
                    )

                    ipc_write = timed(
                        lambda: df.write_ipc(ipc_path)
                    )

                    parquet_write = timed(
                        lambda: df.write_parquet(
                            parquet_path,
                            compression="zstd"
                        )
                    )

                    sqlite_write_time = timed(
                        lambda: create_sqlite_copy(
                            sqlite_path,
                            names,
                            rows
                        )
                    )

                    ipc_read = timed(
                        lambda: pl.read_ipc(ipc_path)
                    )

                    parquet_read = timed(
                        lambda: pl.read_parquet(parquet_path)
                    )

                    sqlite_read_time = timed(
                        lambda: sqlite_full_read(sqlite_path)
                    )

                    print()
                    print("WRITE SPEED")
                    print()

                    for name, elapsed in [
                        ("DataFrame construction", dataframe_write),
                        ("Arrow IPC", ipc_write),
                        ("Parquet", parquet_write),
                        ("SQLite", sqlite_write_time)
                    ]:
                        print(
                            f"{name:25}"
                            f"{elapsed * 1000:12.2f} ms"
                        )

                    print()
                    print("READ SPEED")
                    print()

                    for name, elapsed in [
                        ("Arrow IPC", ipc_read),
                        ("Parquet", parquet_read),
                        ("SQLite", sqlite_read_time)
                    ]:
                        print(
                            f"{name:25}"
                            f"{elapsed * 1000:12.2f} ms"
                        )

                    print()
                    print("STORAGE")
                    print()

                    for name, size in [
                        ("DataFrame RAM", df.estimated_size()),
                        ("Arrow IPC", ipc_path.stat().st_size),
                        ("Parquet", parquet_path.stat().st_size),
                        ("SQLite", sqlite_path.stat().st_size)
                    ]:
                        print(
                            f"{name:25}"
                            f"{mb(size):12.2f} MB"
                        )

                    print()
                    print("READ SPEEDUP vs SQLITE")

                    print(
                        f"IPC: "
                        f"{sqlite_read_time / ipc_read:.2f}x"
                    )

                    print(
                        f"Parquet: "
                        f"{sqlite_read_time / parquet_read:.2f}x"
                    )

                    analytics = benchmark_analytics(
                        df,
                        ipc_path,
                        parquet_path
                    )

                    random_results = benchmark_random_access(
                        df,
                        sqlite_path
                    )

                    results.append({
                        "database": str(db_path),
                        "table": table,
                        "rows": len(rows),
                        "dataframe_write_ms": dataframe_write * 1000,
                        "ipc_write_ms": ipc_write * 1000,
                        "parquet_write_ms": parquet_write * 1000,
                        "sqlite_write_ms": sqlite_write_time * 1000,
                        "ipc_read_ms": ipc_read * 1000,
                        "parquet_read_ms": parquet_read * 1000,
                        "sqlite_read_ms": sqlite_read_time * 1000,
                        "dataframe_ram_mb": mb(df.estimated_size()),
                        "ipc_mb": mb(ipc_path.stat().st_size),
                        "parquet_mb": mb(parquet_path.stat().st_size),
                        "sqlite_mb": mb(sqlite_path.stat().st_size),
                        **random_results,
                        **analytics
                    })

                    processed += 1

                    del df, rows
                    gc.collect()

                except Exception as error:
                    print("Table error:", error)

            conn.close()

        except Exception as error:
            print("Database error:", error)

    bulk_results = benchmark_bulk_writes()

    if results:
        summary = pl.DataFrame(results)

        csv_path = OUTPUT / "results.csv"

        summary.write_csv(csv_path)

        print()
        print("=" * 80)
        print("FINAL SUMMARY")
        print("=" * 80)

        print(summary)

        print()
        print("Results saved:", csv_path)

    print()
    print("=" * 80)
    print("BENCHMARK COMPLETE")
    print("=" * 80)

    print("Files:", OUTPUT)
    print()
    print("Bulk results:", bulk_results)


if __name__ == "__main__":
    main()
EOF