//! Throwaway spike: three stores, the same hot-path operations.
//!
//!   sqlite        one SQLite file, WAL, one connection for each thread
//!   parquet-only  Parquet files are the only state; each read scans a file,
//!                 each write replaces the file (write new, rename)
//!   mem+log       state in memory, each write appended to a commit log,
//!                 Parquet used for snapshots and for analysis
//!
//! Two modes: `durable` (each write reaches the disk before it returns) and
//! `relaxed` (the operating system decides when).
//!
//! Usage: store-bench [issues] [events] [data-dir]

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, RwLock};
use std::time::{Duration, Instant};

use polars::prelude::*;
use rusqlite::{params, Connection, TransactionBehavior};

// ---------------------------------------------------------------- data

#[derive(Clone)]
struct Issue {
    id: String,
    number: i64,
    title: String,
    body: String,
    status: String,
    priority: i64,
    milestone_active: bool,
    created_at: i64,
    lease_holder: Option<String>,
    row_seq: i64,
}

#[derive(Clone)]
struct Event {
    ts: i64,
    tool: String,
    kind: String,
    actor: String,
    issue_id: String,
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
    fn text(&mut self, words: usize) -> String {
        const W: [&str; 16] = [
            "daemon", "lease", "gate", "review", "worker", "merge", "assembly", "ledger",
            "milestone", "refuses", "the", "a", "when", "row", "check", "restart",
        ];
        let mut s = String::new();
        for i in 0..words {
            if i > 0 {
                s.push(' ');
            }
            s.push_str(W[self.below(W.len())]);
        }
        s
    }
}

const STATUSES: [&str; 6] = ["ideation", "ready", "integrating", "review", "approved", "done"];
const TOOLS: [&str; 10] = [
    "issues", "plans", "comms", "knowledge", "governance", "workspaces", "flows", "agents",
    "secrets", "telemetry",
];
const KINDS: [&str; 12] = [
    "issue_claimed", "issue_completed", "session_started", "context_loaded", "code_modified",
    "tests_failed", "tests_passed", "task_created", "review_filed", "lease_taken",
    "status_changed", "run_segment",
];

fn gen_issues(n: usize, rng: &mut Rng) -> Vec<Issue> {
    (0..n)
        .map(|i| Issue {
            // The shape of a UUIDv7 key: 36 characters, ordered by time.
            id: format!("{:012x}-7{:03x}-{:016x}", 0x0190_0000_0000u64 + i as u64, i % 4096, rng.next()),
            number: i as i64 + 1,
            title: rng.text(9),
            body: rng.text(120),
            // About half of the rows are done, as on a board with history.
            status: if rng.below(2) == 0 { "done" } else { STATUSES[rng.below(5)] }.to_string(),
            priority: rng.below(4) as i64,
            milestone_active: rng.below(3) == 0,
            created_at: 1_790_000_000 + i as i64 * 600,
            lease_holder: None,
            row_seq: 1,
        })
        .collect()
}

fn gen_event(issues: &[Issue], i: usize, rng: &mut Rng) -> Event {
    Event {
        ts: 1_790_000_000_000 + i as i64 * 250,
        tool: TOOLS[rng.below(TOOLS.len())].to_string(),
        kind: KINDS[rng.below(KINDS.len())].to_string(),
        actor: format!("agent_{}", rng.below(12)),
        issue_id: issues[rng.below(issues.len())].id.clone(),
        tokens: rng.below(20_000) as i64,
        cost_micros: rng.below(50_000) as i64,
    }
}

fn issues_df(issues: &[Issue]) -> DataFrame {
    df!(
        "id" => issues.iter().map(|r| r.id.clone()).collect::<Vec<_>>(),
        "number" => issues.iter().map(|r| r.number).collect::<Vec<_>>(),
        "title" => issues.iter().map(|r| r.title.clone()).collect::<Vec<_>>(),
        "body" => issues.iter().map(|r| r.body.clone()).collect::<Vec<_>>(),
        "status" => issues.iter().map(|r| r.status.clone()).collect::<Vec<_>>(),
        "priority" => issues.iter().map(|r| r.priority).collect::<Vec<_>>(),
        "milestone_active" => issues.iter().map(|r| r.milestone_active).collect::<Vec<_>>(),
        "created_at" => issues.iter().map(|r| r.created_at).collect::<Vec<_>>(),
        "lease_holder" => issues.iter().map(|r| r.lease_holder.clone()).collect::<Vec<_>>(),
        "row_seq" => issues.iter().map(|r| r.row_seq).collect::<Vec<_>>(),
    )
    .unwrap()
}

fn events_df(events: &[Event]) -> DataFrame {
    df!(
        "ts" => events.iter().map(|e| e.ts).collect::<Vec<_>>(),
        "tool" => events.iter().map(|e| e.tool.clone()).collect::<Vec<_>>(),
        "kind" => events.iter().map(|e| e.kind.clone()).collect::<Vec<_>>(),
        "actor" => events.iter().map(|e| e.actor.clone()).collect::<Vec<_>>(),
        "issue_id" => events.iter().map(|e| e.issue_id.clone()).collect::<Vec<_>>(),
        "tokens" => events.iter().map(|e| e.tokens).collect::<Vec<_>>(),
        "cost_micros" => events.iter().map(|e| e.cost_micros).collect::<Vec<_>>(),
    )
    .unwrap()
}

/// Write a Parquet file so that a reader sees the old file or the new one.
fn write_parquet(df: &mut DataFrame, path: &Path, durable: bool) {
    let tmp = path.with_extension("tmp");
    let mut f = File::create(&tmp).unwrap();
    ParquetWriter::new(&mut f).finish(df).unwrap();
    if durable {
        f.sync_all().unwrap();
    }
    drop(f);
    fs::rename(&tmp, path).unwrap();
}

fn scan(path: &Path) -> LazyFrame {
    LazyFrame::scan_parquet(PlRefPath::new(path.to_str().unwrap()), ScanArgsParquet::default())
        .unwrap()
}

fn events_by_kind(lf: LazyFrame) -> usize {
    lf.group_by([col("kind")])
        .agg([col("tokens").sum(), col("cost_micros").sum(), len()])
        .collect()
        .unwrap()
        .height()
}

// ---------------------------------------------------------------- the store interface

trait Session {
    /// One event, no row change.
    fn append_event(&mut self, e: &Event);
    /// One row by key. Returns its priority.
    fn get(&mut self, id: &str) -> Option<i64>;
    /// One row changed and its event recorded, as one unit.
    fn update_status(&mut self, id: &str, status: &str, e: &Event);
    /// The board list: the first 50 ready rows in the canonical order.
    fn ready_list(&mut self) -> usize;
    /// Take the lease only if no one holds it. True when this caller won.
    fn take_lease(&mut self, id: &str, holder: &str, e: &Event) -> bool;
    /// Tokens and cost for each event kind, over all events.
    fn analytics(&mut self) -> usize;
}

trait Store: Sync {
    fn name(&self) -> &'static str;
    fn session(&self) -> Box<dyn Session + '_>;
    /// How many leases the contention test takes.
    fn lease_n(&self) -> usize;
}

// ---------------------------------------------------------------- sqlite

struct SqliteStore {
    path: PathBuf,
    durable: bool,
}

impl SqliteStore {
    fn open(&self) -> Connection {
        let c = Connection::open(&self.path).unwrap();
        c.busy_timeout(Duration::from_secs(30)).unwrap();
        c.pragma_update(None, "journal_mode", "WAL").unwrap();
        if self.durable {
            // Rust's `sync_all` on macOS is F_FULLFSYNC. `fullfsync` makes
            // SQLite do the same, so the two durable paths are equal.
            c.pragma_update(None, "synchronous", "FULL").unwrap();
            c.pragma_update(None, "fullfsync", "ON").unwrap();
        } else {
            c.pragma_update(None, "synchronous", "NORMAL").unwrap();
        }
        c.pragma_update(None, "cache_size", -65536).unwrap();
        c
    }

    fn create(dir: &Path, durable: bool, issues: &[Issue], events: &[Event]) -> Self {
        let s = SqliteStore { path: dir.join("board.sqlite3"), durable };
        let mut c = s.open();
        c.execute_batch(
            "CREATE TABLE issues (
               id TEXT PRIMARY KEY, number INTEGER, title TEXT, body TEXT, status TEXT,
               priority INTEGER, milestone_active INTEGER, created_at INTEGER,
               lease_holder TEXT, row_seq INTEGER) STRICT;
             CREATE INDEX issues_order ON issues
               (status, milestone_active DESC, priority DESC, created_at, id);
             CREATE TABLE events (
               seq INTEGER PRIMARY KEY, ts INTEGER, tool TEXT, kind TEXT, actor TEXT,
               issue_id TEXT, tokens INTEGER, cost_micros INTEGER) STRICT;",
        )
        .unwrap();
        let tx = c.transaction().unwrap();
        {
            let mut q = tx.prepare("INSERT INTO issues VALUES (?,?,?,?,?,?,?,?,?,?)").unwrap();
            for r in issues {
                q.execute(params![
                    r.id, r.number, r.title, r.body, r.status, r.priority, r.milestone_active,
                    r.created_at, r.lease_holder, r.row_seq
                ])
                .unwrap();
            }
            let mut q = tx.prepare("INSERT INTO events VALUES (NULL,?,?,?,?,?,?,?)").unwrap();
            for e in events {
                q.execute(params![e.ts, e.tool, e.kind, e.actor, e.issue_id, e.tokens, e.cost_micros])
                    .unwrap();
            }
        }
        tx.commit().unwrap();
        s
    }
}

const INSERT_EVENT: &str = "INSERT INTO events VALUES (NULL,?,?,?,?,?,?,?)";

fn sqlite_event(c: &Connection, e: &Event) {
    c.prepare_cached(INSERT_EVENT)
        .unwrap()
        .execute(params![e.ts, e.tool, e.kind, e.actor, e.issue_id, e.tokens, e.cost_micros])
        .unwrap();
}

impl Session for Connection {
    fn append_event(&mut self, e: &Event) {
        sqlite_event(self, e);
    }
    fn get(&mut self, id: &str) -> Option<i64> {
        self.prepare_cached("SELECT priority, status, title FROM issues WHERE id = ?")
            .unwrap()
            .query_row([id], |r| r.get(0))
            .ok()
    }
    fn update_status(&mut self, id: &str, status: &str, e: &Event) {
        let tx = self.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        tx.prepare_cached("UPDATE issues SET status = ?, row_seq = row_seq + 1 WHERE id = ?")
            .unwrap()
            .execute(params![status, id])
            .unwrap();
        sqlite_event(&tx, e);
        tx.commit().unwrap();
    }
    fn ready_list(&mut self) -> usize {
        let mut q = self
            .prepare_cached(
                "SELECT id, number, title, priority FROM issues WHERE status = 'ready'
                 ORDER BY milestone_active DESC, priority DESC, created_at, id LIMIT 50",
            )
            .unwrap();
        let n = q.query_map([], |r| r.get::<_, String>(0)).unwrap().count();
        n
    }
    fn take_lease(&mut self, id: &str, holder: &str, e: &Event) -> bool {
        let tx = self.transaction_with_behavior(TransactionBehavior::Immediate).unwrap();
        let won = tx
            .prepare_cached(
                "UPDATE issues SET lease_holder = ?, row_seq = row_seq + 1
                 WHERE id = ? AND lease_holder IS NULL",
            )
            .unwrap()
            .execute(params![holder, id])
            .unwrap()
            == 1;
        if won {
            sqlite_event(&tx, e);
        }
        tx.commit().unwrap();
        won
    }
    fn analytics(&mut self) -> usize {
        let mut q = self
            .prepare_cached(
                "SELECT kind, sum(tokens), sum(cost_micros), count(*) FROM events GROUP BY kind",
            )
            .unwrap();
        let n = q.query_map([], |r| r.get::<_, i64>(1)).unwrap().count();
        n
    }
}

impl Store for SqliteStore {
    fn name(&self) -> &'static str {
        "sqlite"
    }
    fn session(&self) -> Box<dyn Session + '_> {
        Box::new(self.open())
    }
    fn lease_n(&self) -> usize {
        400
    }
}

// ---------------------------------------------------------------- parquet only

struct ParquetStore {
    dir: PathBuf,
    durable: bool,
    /// Parquet has no check-then-write, so one lock orders the writers.
    write: Mutex<()>,
    part: AtomicU64,
    /// The current issues file. A stand-in for a manifest: a reader opens a
    /// file by path more than once, so a file that is replaced under one name
    /// gives a reader the footer of one version and the data of the next.
    /// Each write makes a new file name instead, and old files stay for a time.
    version: AtomicU64,
}

impl ParquetStore {
    fn create(dir: &Path, durable: bool, issues: &[Issue], events: &[Event]) -> Self {
        fs::create_dir_all(dir.join("events")).unwrap();
        write_parquet(&mut issues_df(issues), &dir.join("issues-00000000.parquet"), durable);
        write_parquet(&mut events_df(events), &dir.join("events/base.parquet"), durable);
        ParquetStore {
            dir: dir.to_path_buf(),
            durable,
            write: Mutex::new(()),
            part: AtomicU64::new(0),
            version: AtomicU64::new(0),
        }
    }
    fn issues_at(&self, v: u64) -> PathBuf {
        self.dir.join(format!("issues-{v:08}.parquet"))
    }
    fn issues(&self) -> PathBuf {
        self.issues_at(self.version.load(Ordering::Acquire))
    }
    /// One event is one small new file. Compaction would merge them later.
    fn event_file(&self, e: &Event) {
        let n = self.part.fetch_add(1, Ordering::Relaxed);
        let path = self.dir.join(format!("events/part-{n:08}.parquet"));
        write_parquet(&mut events_df(std::slice::from_ref(e)), &path, self.durable);
    }
    /// Replace the issues file with `change` applied to the row `id`.
    fn rewrite(&self, id: &str, column: &str, value: Expr) {
        let hit = col("id").eq(lit(id));
        let mut df = scan(&self.issues())
            .with_columns([
                when(hit.clone()).then(value).otherwise(col(column)).alias(column),
                when(hit).then(col("row_seq") + lit(1i64)).otherwise(col("row_seq")).alias("row_seq"),
            ])
            .collect()
            .unwrap();
        // Called under the write lock, so the version moves one step at a time.
        let next = self.version.load(Ordering::Acquire) + 1;
        write_parquet(&mut df, &self.issues_at(next), self.durable);
        self.version.store(next, Ordering::Release);
        if next >= 64 {
            let _ = fs::remove_file(self.issues_at(next - 64));
        }
    }
}

impl Session for &ParquetStore {
    fn append_event(&mut self, e: &Event) {
        self.event_file(e);
    }
    fn get(&mut self, id: &str) -> Option<i64> {
        let df = scan(&self.issues())
            .filter(col("id").eq(lit(id)))
            .select([col("priority"), col("status"), col("title")])
            .collect()
            .unwrap();
        df.column("priority").unwrap().i64().unwrap().get(0)
    }
    fn update_status(&mut self, id: &str, status: &str, e: &Event) {
        let _w = self.write.lock().unwrap();
        // Two files change. A crash between them leaves the row without its
        // event; a real design needs a manifest to make this one unit.
        self.rewrite(id, "status", lit(status));
        self.event_file(e);
    }
    fn ready_list(&mut self) -> usize {
        scan(&self.issues())
            .filter(col("status").eq(lit("ready")))
            .sort_by_exprs(
                [col("milestone_active"), col("priority"), col("created_at"), col("id")],
                SortMultipleOptions::default().with_order_descending_multi([true, true, false, false]),
            )
            .limit(50)
            .select([col("id"), col("number"), col("title"), col("priority")])
            .collect()
            .unwrap()
            .height()
    }
    fn take_lease(&mut self, id: &str, holder: &str, e: &Event) -> bool {
        let _w = self.write.lock().unwrap();
        let free = scan(&self.issues())
            .filter(col("id").eq(lit(id)).and(col("lease_holder").is_null()))
            .select([col("id")])
            .collect()
            .unwrap()
            .height()
            == 1;
        if free {
            self.rewrite(id, "lease_holder", lit(holder));
            self.event_file(e);
        }
        free
    }
    fn analytics(&mut self) -> usize {
        events_by_kind(scan(&self.dir.join("events/*.parquet")))
    }
}

impl Store for ParquetStore {
    fn name(&self) -> &'static str {
        "parquet-only"
    }
    fn session(&self) -> Box<dyn Session + '_> {
        Box::new(self)
    }
    fn lease_n(&self) -> usize {
        25
    }
}

// ---------------------------------------------------------------- memory + commit log

struct MemState {
    issues: Vec<Issue>,
    by_id: HashMap<String, usize>,
    /// Events not yet flushed to a Parquet segment.
    tail: Vec<Event>,
}

struct MemStore {
    dir: PathBuf,
    durable: bool,
    state: RwLock<MemState>,
    /// The log lock orders the writers; readers never take it.
    log: Mutex<File>,
}

impl MemStore {
    fn create(dir: &Path, durable: bool, issues: &[Issue], events: &[Event]) -> Self {
        fs::create_dir_all(dir.join("events")).unwrap();
        write_parquet(&mut issues_df(issues), &dir.join("issues.parquet"), durable);
        write_parquet(&mut events_df(events), &dir.join("events/base.parquet"), durable);
        let log = OpenOptions::new().create(true).append(true).open(dir.join("commit.log")).unwrap();
        MemStore {
            dir: dir.to_path_buf(),
            durable,
            state: RwLock::new(MemState {
                by_id: issues.iter().enumerate().map(|(i, r)| (r.id.clone(), i)).collect(),
                issues: issues.to_vec(),
                tail: Vec::new(),
            }),
            log: Mutex::new(log),
        }
    }

    /// Check under the log lock, make the write durable, then apply it.
    /// Readers wait only for the apply step, never for the disk.
    fn commit(
        &self,
        check: impl FnOnce(&MemState) -> bool,
        line: String,
        apply: impl FnOnce(&mut MemState),
    ) -> bool {
        let mut log = self.log.lock().unwrap();
        if !check(&self.state.read().unwrap()) {
            return false;
        }
        log.write_all(line.as_bytes()).unwrap();
        if self.durable {
            log.sync_data().unwrap();
        }
        apply(&mut self.state.write().unwrap());
        true
    }

    /// The background flush: memory to a Parquet snapshot.
    fn snapshot(&self) {
        let mut df = issues_df(&self.state.read().unwrap().issues);
        write_parquet(&mut df, &self.dir.join("issues.parquet"), self.durable);
    }
}

fn event_line(e: &Event) -> String {
    format!("{}\t{}\t{}\t{}\t{}\t{}\t{}", e.ts, e.tool, e.kind, e.actor, e.issue_id, e.tokens, e.cost_micros)
}

impl Session for &MemStore {
    fn append_event(&mut self, e: &Event) {
        self.commit(|_| true, format!("E\t{}\n", event_line(e)), |s| s.tail.push(e.clone()));
    }
    fn get(&mut self, id: &str) -> Option<i64> {
        let s = self.state.read().unwrap();
        let r = &s.issues[*s.by_id.get(id)?];
        std::hint::black_box((&r.status, &r.title));
        Some(r.priority)
    }
    fn update_status(&mut self, id: &str, status: &str, e: &Event) {
        self.commit(
            |_| true,
            format!("U\t{id}\t{status}\t{}\n", event_line(e)),
            |s| {
                let i = s.by_id[id];
                s.issues[i].status = status.to_string();
                s.issues[i].row_seq += 1;
                s.tail.push(e.clone());
            },
        );
    }
    fn ready_list(&mut self) -> usize {
        // A plain scan and sort, no kept index. An ordered index would make
        // this faster still.
        let s = self.state.read().unwrap();
        let mut ready: Vec<&Issue> = s.issues.iter().filter(|r| r.status == "ready").collect();
        ready.sort_unstable_by(|a, b| {
            (b.milestone_active, b.priority, a.created_at, &a.id)
                .cmp(&(a.milestone_active, a.priority, b.created_at, &b.id))
        });
        ready.truncate(50);
        let out: Vec<(String, i64, String, i64)> =
            ready.iter().map(|r| (r.id.clone(), r.number, r.title.clone(), r.priority)).collect();
        out.len()
    }
    fn take_lease(&mut self, id: &str, holder: &str, e: &Event) -> bool {
        self.commit(
            |s| s.issues[s.by_id[id]].lease_holder.is_none(),
            format!("L\t{id}\t{holder}\t{}\n", event_line(e)),
            |s| {
                let i = s.by_id[id];
                s.issues[i].lease_holder = Some(holder.to_string());
                s.issues[i].row_seq += 1;
                s.tail.push(e.clone());
            },
        )
    }
    fn analytics(&mut self) -> usize {
        // Reads the flushed segments. The unflushed tail is not included.
        events_by_kind(scan(&self.dir.join("events/*.parquet")))
    }
}

impl Store for MemStore {
    fn name(&self) -> &'static str {
        "mem+log"
    }
    fn session(&self) -> Box<dyn Session + '_> {
        Box::new(self)
    }
    fn lease_n(&self) -> usize {
        400
    }
}

// ---------------------------------------------------------------- measurement

struct Row {
    op: &'static str,
    store: &'static str,
    n: usize,
    p50: Duration,
    p99: Duration,
    rate: f64,
    note: String,
}

fn stats(op: &'static str, store: &'static str, mut lat: Vec<Duration>, wall: Duration, note: String) -> Row {
    lat.sort_unstable();
    let n = lat.len();
    Row {
        op,
        store,
        n,
        p50: lat[n / 2],
        p99: lat[(n * 99 / 100).min(n - 1)],
        rate: n as f64 / wall.as_secs_f64(),
        note,
    }
}

/// Run `f` until `max` runs or `budget` time, and record each latency.
fn measure(max: usize, budget: Duration, mut f: impl FnMut(usize)) -> (Vec<Duration>, Duration) {
    let start = Instant::now();
    let mut lat = Vec::with_capacity(max);
    for i in 0..max {
        let t = Instant::now();
        f(i);
        lat.push(t.elapsed());
        if start.elapsed() > budget {
            break;
        }
    }
    (lat, start.elapsed())
}

fn bench(store: &dyn Store, issues: &[Issue], out: &mut Vec<Row>) {
    let name = store.name();
    let budget = Duration::from_secs(3);
    let mut rng = Rng(7);
    let mut s = store.session();
    let none = String::new();
    eprintln!("  {name}");

    let (lat, wall) = measure(15, budget, |_| {
        assert_eq!(s.analytics(), KINDS.len());
    });
    out.push(stats("analytics: group all events by kind", name, lat, wall, none.clone()));

    let (lat, wall) = measure(200_000, budget, |_| {
        let id = &issues[rng.below(issues.len())].id;
        assert!(s.get(id).is_some());
    });
    out.push(stats("lookup one row by key", name, lat, wall, none.clone()));

    let (lat, wall) = measure(20_000, budget, |_| {
        assert!(s.ready_list() > 0);
    });
    out.push(stats("board list: first 50 ready rows", name, lat, wall, none.clone()));

    let (lat, wall) = measure(20_000, budget, |i| s.append_event(&gen_event(issues, i, &mut rng)));
    out.push(stats("append one event", name, lat, wall, none.clone()));

    let (lat, wall) = measure(20_000, budget, |i| {
        let id = &issues[rng.below(issues.len())].id;
        let status = if i % 2 == 0 { "review" } else { "ready" };
        s.update_status(id, status, &gen_event(issues, i, &mut rng));
    });
    out.push(stats("update one row and record its event", name, lat, wall, none.clone()));

    // Lease contention: 4 threads all try to take the same leases. Each lease
    // must have exactly one winner.
    let n = store.lease_n();
    let targets: Vec<&Issue> = issues.iter().take(n).collect();
    let start = Instant::now();
    let (wins, lat) = std::thread::scope(|sc| {
        let handles: Vec<_> = (0..4)
            .map(|t| {
                let targets = &targets;
                sc.spawn(move || {
                    let mut s = store.session();
                    let mut rng = Rng(100 + t);
                    let holder = format!("worker_{t}");
                    let mut wins = 0;
                    let mut lat = Vec::new();
                    for (i, r) in targets.iter().enumerate() {
                        let e = gen_event(issues, i, &mut rng);
                        let t0 = Instant::now();
                        if s.take_lease(&r.id, &holder, &e) {
                            wins += 1;
                        }
                        lat.push(t0.elapsed());
                    }
                    (wins, lat)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).fold((0, Vec::new()), |mut a, (w, l)| {
            a.0 += w;
            a.1.extend(l);
            a
        })
    });
    let verdict = if wins == n { "one winner for each lease".into() } else { format!("WRONG: {wins} winners for {n} leases") };
    out.push(stats("lease take, 4 threads on the same rows", name, lat, start.elapsed(), verdict));

    // Reads while a writer runs without a pause.
    let stop = AtomicBool::new(false);
    let (lat, wall, writes) = std::thread::scope(|sc| {
        let stop = &stop;
        let writer = sc.spawn(move || {
            let mut s = store.session();
            let mut rng = Rng(55);
            let mut n = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let id = &issues[rng.below(issues.len())].id;
                s.update_status(id, if n % 2 == 0 { "review" } else { "ready" }, &gen_event(issues, n, &mut rng));
                n += 1;
            }
            n
        });
        let (lat, wall) = measure(usize::MAX >> 40, Duration::from_secs(2), |_| {
            let id = &issues[rng.below(issues.len())].id;
            assert!(s.get(id).is_some());
        });
        stop.store(true, Ordering::Relaxed);
        (lat, wall, writer.join().unwrap())
    });
    out.push(stats("lookup while a writer runs", name, lat, wall, format!("{writes} writes in the same time")));
}

fn fmt(d: Duration) -> String {
    let us = d.as_secs_f64() * 1e6;
    if us < 1.0 {
        format!("{:.0} ns", us * 1000.0)
    } else if us < 1000.0 {
        format!("{us:.1} µs")
    } else {
        format!("{:.2} ms", us / 1000.0)
    }
}

fn dir_size(dir: &Path) -> u64 {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            let m = e.metadata().unwrap();
            if m.is_dir() { dir_size(&e.path()) } else { m.len() }
        })
        .sum()
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let n_issues: usize = args.get(1).map(|s| s.parse().unwrap()).unwrap_or(6_000);
    let n_events: usize = args.get(2).map(|s| s.parse().unwrap()).unwrap_or(1_000_000);
    let root = PathBuf::from(args.get(3).cloned().unwrap_or_else(|| "data".into()));

    let mut rng = Rng(42);
    let issues = gen_issues(n_issues, &mut rng);
    let events: Vec<Event> = (0..n_events).map(|i| gen_event(&issues, i, &mut rng)).collect();
    println!("# Store benchmark\n\n{n_issues} issues, {n_events} events.\n");

    for (mode, durable) in [("durable", true), ("relaxed", false)] {
        eprintln!("{mode}: setup");
        let dir = root.join(mode);
        let _ = fs::remove_dir_all(&dir);
        for d in ["sqlite", "parquet", "mem"] {
            fs::create_dir_all(dir.join(d)).unwrap();
        }

        let t = Instant::now();
        let sqlite = SqliteStore::create(&dir.join("sqlite"), durable, &issues, &events);
        let load_sqlite = t.elapsed();
        let t = Instant::now();
        let parquet = ParquetStore::create(&dir.join("parquet"), durable, &issues, &events);
        let load_parquet = t.elapsed();
        let mem = MemStore::create(&dir.join("mem"), durable, &issues, &events);

        println!("## Mode: {mode}\n");
        println!(
            "Load and size before the run: sqlite {} / {:.1} MB, parquet {} / {:.1} MB.\n",
            fmt(load_sqlite),
            dir_size(&dir.join("sqlite")) as f64 / 1e6,
            fmt(load_parquet),
            dir_size(&dir.join("parquet")) as f64 / 1e6,
        );

        let mut rows = Vec::new();
        for store in [&sqlite as &dyn Store, &parquet, &mem] {
            bench(store, &issues, &mut rows);
        }
        let (lat, wall) = measure(20, Duration::from_secs(3), |_| mem.snapshot());
        rows.push(stats("snapshot all issues to Parquet", "mem+log", lat, wall, String::new()));

        println!("| operation | store | runs | p50 | p99 | per second | note |");
        println!("|---|---|---:|---:|---:|---:|---|");
        let mut ops: Vec<&str> = Vec::new();
        for r in &rows {
            if !ops.contains(&r.op) {
                ops.push(r.op);
            }
        }
        for op in ops {
            for r in rows.iter().filter(|r| r.op == op) {
                println!(
                    "| {} | {} | {} | {} | {} | {:.0} | {} |",
                    r.op, r.store, r.n, fmt(r.p50), fmt(r.p99), r.rate, r.note
                );
            }
        }
        println!();
    }
}
