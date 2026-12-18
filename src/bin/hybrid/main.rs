//! The "hybrid data architecture" ladder from the screenshot, in Rust.
//!
//! One aggregate query, answered ten ways, from "parse a CSV file" to "return
//! the stored result". The ladder runs on two data sets:
//!
//!   replica  three integer columns, as in the screenshot
//!   ours     the events of this repository
//!
//! Usage: hybrid [data-dir]

mod fast;
mod pq;
mod sqlite;

use std::collections::HashMap;
use std::fs::{self, File};
use std::hint::black_box;
use std::path::{Path, PathBuf};
use std::time::Instant;

use polars::prelude::*;
use polars::sql::SQLContext;

/// Polars allocates much. Its Python wheel ships with this kind of allocator.
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

const HISTORY: usize = 1_000_000;
const INCOMING: usize = 10_000;
const RUNS: usize = 30;
/// The query keeps the events from this partition on. Earlier ones can be pruned.
const PRUNED_PARTS: i64 = 4;

// ---------------------------------------------------------------- measurement

struct Row {
    name: String,
    median_us: f64,
    p95_us: f64,
    bytes: usize,
}

/// `RUNS` samples. One sample is the mean time of `iters` calls, in microseconds.
fn measure<T>(iters: usize, mut f: impl FnMut() -> T) -> (f64, f64) {
    let mut samples: Vec<f64> = (0..RUNS)
        .map(|_| {
            let t = Instant::now();
            for _ in 0..iters {
                black_box(f());
            }
            t.elapsed().as_nanos() as f64 / 1000.0 / iters as f64
        })
        .collect();
    samples.sort_by(|a, b| a.total_cmp(b));
    ((samples[RUNS / 2 - 1] + samples[RUNS / 2]) / 2.0, samples[RUNS * 95 / 100 - 1])
}

/// `base` is the median of the row that each speedup is measured against.
fn print_table(title: &str, rows: &[Row], base: f64) {
    println!("\n### {title}\n");
    println!("| Architecture | Median µs | P95 µs | MiB | Speedup |");
    println!("|---|---:|---:|---:|---:|");
    for r in rows {
        println!(
            "| {} | {:.3} | {:.3} | {:.6} | {:.2}x |",
            r.name,
            r.median_us,
            r.p95_us,
            r.bytes as f64 / 1048576.0,
            base / r.median_us
        );
    }
}

fn path_size(path: &Path) -> usize {
    let m = fs::metadata(path).unwrap();
    if m.is_dir() {
        fs::read_dir(path).unwrap().map(|e| path_size(&e.unwrap().path())).sum()
    } else {
        m.len() as usize
    }
}

// ---------------------------------------------------------------- the query shape

/// A data set and its query: keep `ts >= cutoff`, group by `key`, sum `sums`,
/// count the rows.
struct Shape {
    name: &'static str,
    history: DataFrame,
    delta: DataFrame,
    key: &'static str,
    sums: &'static [&'static str],
    count: bool,
    /// The width of one partition, in units of `ts`.
    bucket: i64,
    cutoff_bucket: i64,
}

impl Shape {
    fn cutoff(&self) -> i64 {
        self.cutoff_bucket * self.bucket
    }

    fn sql(&self, partitioned: bool) -> String {
        let mut out: Vec<String> = vec![self.key.to_string()];
        out.extend(self.sums.iter().map(|s| format!("SUM({s}) AS {s}")));
        if self.count {
            out.push("CAST(COUNT(*) AS BIGINT) AS events".into());
        }
        let prune = if partitioned { format!("bucket >= {} AND ", self.cutoff_bucket) } else { String::new() };
        format!(
            "SELECT {} FROM events WHERE {prune}ts >= {} GROUP BY {} ORDER BY {}",
            out.join(", "),
            self.cutoff(),
            self.key,
            self.key
        )
    }

    fn native(&self, lf: LazyFrame) -> DataFrame {
        let mut aggs: Vec<Expr> = self.sums.iter().map(|s| col(*s).sum()).collect();
        if self.count {
            aggs.push(len().cast(DataType::Int64).alias("events"));
        }
        lf.filter(col("ts").gt_eq(lit(self.cutoff())))
            .group_by([col(self.key)])
            .agg(aggs)
            .sort([self.key], Default::default())
            .collect()
            .unwrap()
    }

    /// Two or more partial results into one.
    fn merge(&self, states: &[&DataFrame]) -> DataFrame {
        let lfs: Vec<LazyFrame> = states.iter().map(|s| (*s).clone().lazy()).collect();
        concat(lfs, UnionArgs::default())
            .unwrap()
            .group_by([col(self.key)])
            .agg([all().as_expr().sum()])
            .sort([self.key], Default::default())
            .collect()
            .unwrap()
    }

    fn with_bucket(&self, lf: LazyFrame) -> LazyFrame {
        lf.with_column((col("ts").floor_div(lit(self.bucket))).alias("bucket"))
    }
}

fn run_sql(lf: LazyFrame, query: &str) -> DataFrame {
    let mut ctx = SQLContext::new();
    ctx.register("events", lf);
    ctx.execute(query).unwrap().collect().unwrap()
}

fn plref(path: &Path) -> PlRefPath {
    PlRefPath::new(path.to_str().unwrap())
}

fn scan_parquet(path: &Path) -> LazyFrame {
    LazyFrame::scan_parquet(plref(path), ScanArgsParquet::default()).unwrap()
}

fn write_parquet(df: &DataFrame, path: &Path) {
    ParquetWriter::new(File::create(path).unwrap())
        .with_compression(ParquetCompression::Zstd(None))
        // The layout that the Python writer makes by default.
        .with_row_group_size(Some(122_880))
        .finish(&mut df.clone())
        .unwrap();
}

/// The ten architectures of the screenshot, each with plain Polars calls.
fn polars_ladder(s: &Shape, dir: &Path) -> Vec<Row> {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir).unwrap();
    let mut full = s.history.vstack(&s.delta).unwrap();
    full.rechunk_mut();

    let csv = dir.join("events.csv");
    let parquet = dir.join("events.parquet");
    let ipc = dir.join("events.arrow");
    let history = dir.join("history.parquet");
    let parts = dir.join("parts");

    CsvWriter::new(File::create(&csv).unwrap()).finish(&mut full.clone()).unwrap();
    write_parquet(&full, &parquet);
    // One record batch for each 262,144 rows, as the Python writer makes.
    let mut batched = full.slice(0, 262_144);
    for start in (262_144..full.height()).step_by(262_144) {
        batched.vstack_mut(&full.slice(start as i64, 262_144)).unwrap();
    }
    IpcWriter::new(File::create(&ipc).unwrap())
        .with_compression(Some(IpcCompression::ZSTD(Default::default())))
        .finish(&mut batched)
        .unwrap();
    write_parquet(&s.history, &history);
    let bucketed = s.with_bucket(s.history.clone().lazy()).collect().unwrap();
    let ids = bucketed.column("bucket").unwrap().as_materialized_series().unique().unwrap();
    for b in ids.i64().unwrap().into_no_null_iter() {
        let part = bucketed
            .clone()
            .lazy()
            .filter(col("bucket").eq(lit(b)))
            .select([all().exclude_cols(["bucket"]).as_expr()])
            .collect()
            .unwrap();
        let folder = parts.join(format!("bucket={b}"));
        fs::create_dir_all(&folder).unwrap();
        write_parquet(&part, &folder.join("part.parquet"));
    }

    let sql = s.sql(false);
    let sql_parts = s.sql(true);
    let history_state = s.native(s.history.clone().lazy());
    let delta_state = s.native(s.delta.clone().lazy());
    let expected = s.merge(&[&history_state, &delta_state]);
    let mut materialized: HashMap<String, DataFrame> = HashMap::new();
    materialized.insert(sql.clone(), expected.clone());

    let mut columns: Vec<Expr> = s.history.get_column_names().iter().map(|c| col(c.as_str())).collect();
    columns.push(col("bucket"));
    let delta_bucketed = s.with_bucket(s.delta.clone().lazy()).collect().unwrap();
    let parts_glob = parts.join("**/*.parquet");
    let hive = ScanArgsParquet { hive_options: HiveOptions::new_enabled(), ..Default::default() };

    let ram = full.estimated_size();
    let delta_ram = s.delta.estimated_size();
    let mut rows = Vec::new();
    let mut add = |name: &str, bytes: usize, iters: usize, f: &dyn Fn() -> DataFrame| {
        assert!(f().equals(&expected), "{name}: wrong result");
        let (median_us, p95_us) = measure(iters, f);
        eprintln!("  completed: {name}");
        rows.push(Row { name: name.into(), median_us, p95_us, bytes });
    };

    add("01 CSV + SQL", path_size(&csv), 1, &|| {
        run_sql(LazyCsvReader::new(plref(&csv)).finish().unwrap(), &sql)
    });
    add("02 Parquet + SQL", path_size(&parquet), 1, &|| run_sql(scan_parquet(&parquet), &sql));
    add("03 Arrow IPC + SQL", path_size(&ipc), 1, &|| {
        run_sql(LazyFrame::scan_ipc(plref(&ipc), Default::default(), Default::default()).unwrap(), &sql)
    });
    add("04 RAM + SQL", ram, 1, &|| run_sql(full.clone().lazy(), &sql));
    add("05 RAM + native expressions", ram, 1, &|| s.native(full.clone().lazy()));
    add("06 Parquet + hot RAM delta", path_size(&history) + delta_ram, 1, &|| {
        let lf = concat([scan_parquet(&history), s.delta.clone().lazy()], UnionArgs::default()).unwrap();
        run_sql(lf, &sql)
    });
    add("07 Partition pruning + Parquet", path_size(&parts) + delta_ram, 1, &|| {
        let scan = LazyFrame::scan_parquet(plref(&parts_glob), hive.clone()).unwrap().select(columns.clone());
        let lf = concat([scan, delta_bucketed.clone().lazy()], UnionArgs::default()).unwrap();
        run_sql(lf, &sql_parts)
    });
    add("08 Precomputed history + delta", history_state.estimated_size() + delta_ram, 1, &|| {
        s.merge(&[&history_state, &s.native(s.delta.clone().lazy())])
    });
    add(
        "09 Precomputed history + summary",
        history_state.estimated_size() + delta_state.estimated_size(),
        1,
        &|| s.merge(&[&history_state, &delta_state]),
    );
    add("10 Materialized result", expected.estimated_size(), 1000, &|| materialized[&sql].clone());
    rows
}

/// The two side sections of the screenshot: fold new events into a stored
/// state, and find one event by its key.
fn side_sections(s: &Shape) {
    let history_state = s.native(s.history.clone().lazy());
    let expected = s.merge(&[&history_state, &s.native(s.delta.clone().lazy())]);
    let update = || s.merge(&[&history_state, &s.native(s.delta.clone().lazy())]);
    assert!(update().equals(&expected));
    let (median_us, _) = measure(1, update);
    println!("\nIncremental state update, {}:\n", s.name);
    println!("| | |\n|---|---:|");
    println!("| New events | {INCOMING} |");
    println!("| Update latency | {median_us:.2} µs |");
    println!("| Events for each second | {:.0} |", INCOMING as f64 / median_us * 1e6);
    println!("| State bytes | {} |", expected.estimated_size());
    println!("| Scan of the history | not needed |");

    let mut full = s.history.vstack(&s.delta).unwrap();
    full.rechunk_mut();
    let value = s.sums[0];
    let keys: Vec<i64> = full.column("ts").unwrap().i64().unwrap().into_no_null_iter().collect();
    let values: Vec<i64> = full.column(value).unwrap().i64().unwrap().into_no_null_iter().collect();
    let (first, step) = (keys[0], keys[1] - keys[0]);
    let mut rng = Rng(42);
    let probes: Vec<i64> = (0..1000).map(|_| keys[rng.below(keys.len())]).collect();

    let scan = |k: i64| {
        let hit = full.clone().lazy().filter(col("ts").eq(lit(k))).collect().unwrap();
        hit.column(value).unwrap().i64().unwrap().get(0).unwrap()
    };
    let indexed = |k: i64| values[keys.binary_search(&k).unwrap()];
    let direct = |k: i64| values[((k - first) / step) as usize];
    for &k in &probes[..50] {
        assert!(scan(k) == direct(k) && indexed(k) == direct(k));
    }
    let run = |f: &dyn Fn(i64) -> i64| {
        let mut i = 0;
        measure(probes.len(), || {
            i = (i + 1) % probes.len();
            f(black_box(probes[i]))
        })
        .0 * 1000.0
    };
    let (scan_ns, indexed_ns, direct_ns) = (run(&scan), run(&indexed), run(&direct));
    println!("\nPoint lookup, {}:\n", s.name);
    println!("| Method | Median ns | Speedup |\n|---|---:|---:|");
    println!("| DataFrame filter | {scan_ns:.0} | 1.00x |");
    println!("| Sorted binary search | {indexed_ns:.1} | {:.2}x |", scan_ns / indexed_ns);
    println!("| Direct offset lookup | {direct_ns:.1} | {:.2}x |", scan_ns / direct_ns);
}

// ---------------------------------------------------------------- data: replica

fn replica_frame(start: usize, count: usize) -> DataFrame {
    let i = (start..start + count).map(|i| i as i64);
    df!(
        "ts" => i.clone().map(|i| 1_700_000_000 + i).collect::<Vec<_>>(),
        "category" => i.clone().map(|i| i % 10).collect::<Vec<_>>(),
        "value" => i.map(|i| (i * 7919) % 100_000).collect::<Vec<_>>(),
    )
    .unwrap()
}

// ---------------------------------------------------------------- data: ours

#[derive(Clone, Copy)]
struct Event {
    ts: i64,
    tool: u8,
    kind: u8,
    actor: u8,
    issue: u32,
    tokens: i64,
    cost_micros: i64,
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

const N_ISSUES: usize = 6_000;
const TS0: i64 = 1_790_000_000_000;
const TS_STEP: i64 = 250;
const TOOLS: [&str; 10] = [
    "issues", "plans", "comms", "knowledge", "governance", "workspaces", "flows", "agents",
    "secrets", "telemetry",
];
const KINDS: [&str; 12] = [
    "issue_claimed", "issue_completed", "session_started", "context_loaded", "code_modified",
    "tests_failed", "tests_passed", "task_created", "review_filed", "lease_taken",
    "status_changed", "run_segment",
];

/// The same shape as the issue keys in `main.rs`: 36 characters, ordered by time.
fn issue_ids(rng: &mut Rng) -> Vec<String> {
    (0..N_ISSUES)
        .map(|i| format!("{:012x}-7{:03x}-{:016x}", 0x0190_0000_0000u64 + i as u64, i % 4096, rng.next()))
        .collect()
}

/// The same value ranges as `gen_event` in `main.rs`.
fn gen_events(start: usize, count: usize, rng: &mut Rng) -> Vec<Event> {
    (start..start + count)
        .map(|i| Event {
            ts: TS0 + i as i64 * TS_STEP,
            tool: rng.below(TOOLS.len()) as u8,
            kind: rng.below(KINDS.len()) as u8,
            actor: rng.below(12) as u8,
            issue: rng.below(N_ISSUES) as u32,
            tokens: rng.below(20_000) as i64,
            cost_micros: rng.below(50_000) as i64,
        })
        .collect()
}

/// The events as `main.rs` stores them: each name and each key is a string.
fn events_frame(events: &[Event], ids: &[String]) -> DataFrame {
    df!(
        "ts" => events.iter().map(|e| e.ts).collect::<Vec<_>>(),
        "tool" => events.iter().map(|e| TOOLS[e.tool as usize]).collect::<Vec<_>>(),
        "kind" => events.iter().map(|e| KINDS[e.kind as usize]).collect::<Vec<_>>(),
        "actor" => events.iter().map(|e| format!("agent_{}", e.actor)).collect::<Vec<_>>(),
        "issue_id" => events.iter().map(|e| ids[e.issue as usize].as_str()).collect::<Vec<_>>(),
        "tokens" => events.iter().map(|e| e.tokens).collect::<Vec<_>>(),
        "cost_micros" => events.iter().map(|e| e.cost_micros).collect::<Vec<_>>(),
    )
    .unwrap()
}

// ---------------------------------------------------------------- main

fn main() {
    let root = PathBuf::from(std::env::args().nth(1).unwrap_or_else(|| "data/hybrid".into()));
    println!("# Hybrid data architecture benchmark\n");
    println!("{HISTORY} historical events, {INCOMING} incoming events, {RUNS} runs for each test.");

    let only_fast = std::env::var("ONLY_FAST").is_ok();
    eprintln!("replica");
    let replica = Shape {
        name: "replica",
        history: replica_frame(0, HISTORY),
        delta: replica_frame(HISTORY, INCOMING),
        key: "category",
        sums: &["value"],
        count: false,
        bucket: 86_400,
        cutoff_bucket: 1_700_000_000 / 86_400 + PRUNED_PARTS,
    };
    if !only_fast {
        let rows = polars_ladder(&replica, &root.join(replica.name));
        print_table("Replica of the screenshot: three integer columns, Polars", &rows, rows[0].median_us);
        side_sections(&replica);
    }

    eprintln!("ours, naive");
    let mut rng = Rng(42);
    let ids = issue_ids(&mut rng);
    let history = gen_events(0, HISTORY, &mut rng);
    let delta = gen_events(HISTORY, INCOMING, &mut rng);
    let bucket = 6 * 3_600_000;
    let ours = Shape {
        name: "ours-naive",
        history: events_frame(&history, &ids),
        delta: events_frame(&delta, &ids),
        key: "kind",
        sums: &["tokens", "cost_micros"],
        count: true,
        bucket,
        cutoff_bucket: TS0 / bucket + PRUNED_PARTS,
    };
    // `ONLY_FAST=<median of the CSV row>` skips the slow ladders. For work on the fast rows.
    let base = match std::env::var("ONLY_FAST") {
        Ok(v) => v.parse().unwrap(),
        Err(_) => {
            let rows = polars_ladder(&ours, &root.join(ours.name));
            print_table("Our events, stored as they are today, Polars", &rows, rows[0].median_us);
            side_sections(&ours);
            rows[0].median_us
        }
    };

    eprintln!("ours, fast");
    let fast = fast::ladder(&history, &delta, ours.cutoff(), bucket, &root.join("ours-fast"));
    print_table("Our events, in a layout made for the query. Speedup is against the CSV row above", &fast, base);
    fast::side_sections(&history, &delta, &ids);

    eprintln!("ours, sqlite");
    let expected = fast::expected(&history, &delta, ours.cutoff());
    let rows = sqlite::ladder(&history, &delta, &ids, ours.cutoff(), bucket, &root.join("ours-sqlite"), &expected);
    print_table("Our events in SQLite. Speedup is against the same CSV row", &rows, base);
}
