//! Our events in a layout made for the query.
//!
//! Each name is a small integer code, each number has the narrowest type that
//! holds it, and the rows are in time order. The query is then a loop over
//! three arrays, and the time filter is a binary search.

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use memmap2::Mmap;
use polars::prelude::*;
use polars::sql::SQLContext;
use rayon::prelude::*;

use crate::{measure, path_size, plref, Event, Row, KINDS};

/// Slots in a state. A power of two, so that `kind & 15` needs no bounds check.
const SLOTS: usize = 16;

/// The answer of the query before the kinds get their names: three sums for
/// each kind. Two states add to the state of both inputs together.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct State {
    tokens: [u64; SLOTS],
    cost: [u64; SLOTS],
    events: [u64; SLOTS],
}

impl State {
    pub const ZERO: State = State { tokens: [0; SLOTS], cost: [0; SLOTS], events: [0; SLOTS] };

    #[inline]
    pub fn push(&mut self, kind: u8, tokens: u32, cost: u32) {
        let k = (kind & 15) as usize;
        self.tokens[k] += tokens as u64;
        self.cost[k] += cost as u64;
        self.events[k] += 1;
    }

    /// Add the sums of `events` rows of one kind.
    #[inline]
    pub fn add_run(&mut self, kind: u8, tokens: u64, cost: u64, events: u64) {
        let k = (kind & 15) as usize;
        self.tokens[k] += tokens;
        self.cost[k] += cost;
        self.events[k] += events;
    }

    #[inline]
    pub fn add(mut self, other: &State) -> State {
        for k in 0..SLOTS {
            self.tokens[k] += other.tokens[k];
            self.cost[k] += other.cost[k];
            self.events[k] += other.events[k];
        }
        self
    }

    /// One thread. Four tables in turn, so that two rows of the same kind in
    /// sequence do not wait for each other. One table entry is 32 bytes: the
    /// three sums of a kind are in one cache line.
    pub fn of(kind: &[u8], tokens: &[u32], cost: &[u32]) -> State {
        let n = kind.len();
        let (tokens, cost) = (&tokens[..n], &cost[..n]);
        let mut lanes = [[[0u64; 4]; SLOTS]; 4];
        let mut rows = kind.chunks_exact(4).zip(tokens.chunks_exact(4)).zip(cost.chunks_exact(4));
        for ((k, t), c) in &mut rows {
            for l in 0..4 {
                let slot = &mut lanes[l][(k[l] & 15) as usize];
                slot[0] += t[l] as u64;
                slot[1] += c[l] as u64;
                slot[2] += 1;
            }
        }
        let mut s = State::ZERO;
        for i in n - n % 4..n {
            s.push(kind[i], tokens[i], cost[i]);
        }
        for lane in &lanes {
            for k in 0..SLOTS {
                s.tokens[k] += lane[k][0];
                s.cost[k] += lane[k][1];
                s.events[k] += lane[k][2];
            }
        }
        s
    }

    /// All cores.
    pub fn of_parallel(kind: &[u8], tokens: &[u32], cost: &[u32]) -> State {
        const CHUNK: usize = 1 << 16;
        if kind.len() <= CHUNK {
            return State::of(kind, tokens, cost);
        }
        kind.par_chunks(CHUNK)
            .zip(tokens.par_chunks(CHUNK))
            .zip(cost.par_chunks(CHUNK))
            .map(|((k, t), c)| State::of(k, t, c))
            .reduce(|| State::ZERO, |a, b| a.add(&b))
    }
}

/// The result as a caller gets it: one line for each kind, in name order.
pub type Answer = Vec<(&'static str, u64, u64, u64)>;

fn name_order() -> [usize; KINDS.len()] {
    let mut order: [usize; KINDS.len()] = std::array::from_fn(|i| i);
    order.sort_by_key(|&i| KINDS[i]);
    order
}

fn answer(s: &State, order: &[usize]) -> Answer {
    order.iter().filter(|&&k| s.events[k] > 0).map(|&k| (KINDS[k], s.tokens[k], s.cost[k], s.events[k])).collect()
}

/// A result frame from Polars, with kind codes, as an `Answer`.
fn answer_of_frame(df: &DataFrame, order: &[usize]) -> Answer {
    let u = |name: &str| df.column(name).unwrap().cast(&DataType::UInt64).unwrap();
    let (kind, tokens, cost, events) = (u("kind"), u("tokens"), u("cost"), u("events"));
    let (kind, tokens, cost, events) =
        (kind.u64().unwrap(), tokens.u64().unwrap(), cost.u64().unwrap(), events.u64().unwrap());
    let mut s = State::ZERO;
    for i in 0..df.height() {
        let k = kind.get(i).unwrap() as usize;
        s.tokens[k] = tokens.get(i).unwrap();
        s.cost[k] = cost.get(i).unwrap();
        s.events[k] = events.get(i).unwrap();
    }
    answer(&s, order)
}

/// The events as arrays, one for each column.
pub struct Columns {
    ts: Vec<i64>,
    issue: Vec<u32>,
    tokens: Vec<u32>,
    cost: Vec<u32>,
    kind: Vec<u8>,
    tool: Vec<u8>,
    actor: Vec<u8>,
}

impl Columns {
    pub fn new(events: &[Event]) -> Columns {
        Columns {
            ts: events.iter().map(|e| e.ts).collect(),
            issue: events.iter().map(|e| e.issue).collect(),
            tokens: events.iter().map(|e| e.tokens as u32).collect(),
            cost: events.iter().map(|e| e.cost_micros as u32).collect(),
            kind: events.iter().map(|e| e.kind).collect(),
            tool: events.iter().map(|e| e.tool).collect(),
            actor: events.iter().map(|e| e.actor).collect(),
        }
    }

    fn frame(&self) -> DataFrame {
        df!(
            "ts" => &self.ts, "tool" => &self.tool, "kind" => &self.kind, "actor" => &self.actor,
            "issue" => &self.issue, "tokens" => &self.tokens, "cost" => &self.cost,
        )
        .unwrap()
    }

    fn view(&self) -> View<'_> {
        View { ts: &self.ts, tokens: &self.tokens, cost: &self.cost, kind: &self.kind }
    }

    fn bytes(&self) -> usize {
        self.ts.len() * 23
    }

    /// The rows in time order, `rows` for each row group.
    fn groups(&self, rows: usize) -> Vec<crate::pq::Group<'_>> {
        (0..self.ts.len())
            .step_by(rows)
            .map(|a| {
                let b = (a + rows).min(self.ts.len());
                crate::pq::Group { ts: &self.ts[a..b], kind: &self.kind[a..b], tokens: &self.tokens[a..b], cost: &self.cost[a..b] }
            })
            .collect()
    }

    /// One file: a row count, then each column whole. Each column starts at a
    /// multiple of 8 bytes, so a mapped file can be read in place.
    fn write(&self, path: &Path) {
        fn raw<T>(v: &[T]) -> &[u8] {
            unsafe { std::slice::from_raw_parts(v.as_ptr() as *const u8, std::mem::size_of_val(v)) }
        }
        let mut f = File::create(path).unwrap();
        f.write_all(&(self.ts.len() as u64).to_le_bytes()).unwrap();
        for column in [raw(&self.ts), raw(&self.issue), raw(&self.tokens), raw(&self.cost), raw(&self.kind), raw(&self.tool), raw(&self.actor)] {
            f.write_all(column).unwrap();
            f.write_all(&[0u8; 8][..(8 - column.len() % 8) % 8]).unwrap();
        }
    }
}

/// The four columns that the query reads.
#[derive(Clone, Copy)]
struct View<'a> {
    ts: &'a [i64],
    tokens: &'a [u32],
    cost: &'a [u32],
    kind: &'a [u8],
}

impl<'a> View<'a> {
    /// The rows with `ts >= cutoff`. The rows are in time order, so this is a
    /// binary search and no row before the cutoff is read.
    fn since(self, cutoff: i64) -> View<'a> {
        let from = self.ts.partition_point(|&t| t < cutoff);
        View { ts: &self.ts[from..], tokens: &self.tokens[from..], cost: &self.cost[from..], kind: &self.kind[from..] }
    }
    fn state(self) -> State {
        State::of(self.kind, self.tokens, self.cost)
    }
    fn state_parallel(self) -> State {
        State::of_parallel(self.kind, self.tokens, self.cost)
    }
}

/// The same rows, in another order: by partition, then by kind, then by time.
/// The rows of one kind in one partition are then one run, and the sum of a
/// run is a plain sum of an array with no kind to read and no table to index.
pub struct Clustered {
    ts: Vec<i64>,
    tokens: Vec<u32>,
    cost: Vec<u32>,
    /// The first `ts` of each partition, and one more at the end.
    starts: Vec<i64>,
    /// `runs[partition * SLOTS + kind]` is where that run starts in the arrays.
    runs: Vec<usize>,
}

pub fn sum(v: &[u32]) -> u64 {
    v.iter().map(|&x| x as u64).sum()
}

impl Clustered {
    pub fn new(c: &Columns, bucket: i64) -> Clustered {
        let part = |ts: i64| ts / bucket;
        let first = part(c.ts[0]);
        let parts = (part(*c.ts.last().unwrap()) - first + 1) as usize;
        let mut index: Vec<usize> = (0..c.ts.len()).collect();
        // The sort is stable, so each run stays in time order.
        index.sort_by_key(|&i| (part(c.ts[i]), c.kind[i]));
        let mut runs = vec![0usize; parts * SLOTS + 1];
        for &i in &index {
            runs[(part(c.ts[i]) - first) as usize * SLOTS + c.kind[i] as usize + 1] += 1;
        }
        for r in 1..runs.len() {
            runs[r] += runs[r - 1];
        }
        Clustered {
            ts: index.iter().map(|&i| c.ts[i]).collect(),
            tokens: index.iter().map(|&i| c.tokens[i]).collect(),
            cost: index.iter().map(|&i| c.cost[i]).collect(),
            starts: (0..=parts as i64).map(|p| (first + p) * bucket).collect(),
            runs,
        }
    }

    fn bytes(&self) -> usize {
        self.ts.len() * 16 + self.runs.len() * 8 + self.starts.len() * 8
    }

    /// The kind of each row. The arrays do not hold it: the runs say it.
    fn kinds(&self) -> Vec<u8> {
        let mut kind = vec![0u8; self.ts.len()];
        for r in 0..self.runs.len() - 1 {
            kind[self.runs[r]..self.runs[r + 1]].fill((r % SLOTS) as u8);
        }
        kind
    }

    /// One row group for each partition.
    fn groups<'a>(&'a self, kind: &'a [u8]) -> Vec<crate::pq::Group<'a>> {
        (0..self.starts.len() - 1)
            .map(|p| {
                let (a, b) = (self.runs[p * SLOTS], self.runs[(p + 1) * SLOTS]);
                crate::pq::Group { ts: &self.ts[a..b], kind: &kind[a..b], tokens: &self.tokens[a..b], cost: &self.cost[a..b] }
            })
            .collect()
    }

    fn view(&self) -> ClusteredView<'_> {
        ClusteredView { ts: &self.ts, tokens: &self.tokens, cost: &self.cost, starts: &self.starts, runs: &self.runs }
    }

    fn state(&self, cutoff: i64) -> State {
        self.view().state(cutoff)
    }

    fn state_parallel(&self, cutoff: i64) -> State {
        self.view().state_parallel(cutoff)
    }

    /// One file: two counts, the two small tables, then each column whole.
    /// Each part starts at a multiple of 8 bytes. For a 64-bit machine.
    fn write(&self, path: &Path) {
        fn raw<T>(v: &[T]) -> &[u8] {
            unsafe { std::slice::from_raw_parts(v.as_ptr() as *const u8, std::mem::size_of_val(v)) }
        }
        let mut f = File::create(path).unwrap();
        f.write_all(&(self.ts.len() as u64).to_le_bytes()).unwrap();
        f.write_all(&(self.starts.len() as u64 - 1).to_le_bytes()).unwrap();
        for part in [raw(&self.starts), raw(&self.runs), raw(&self.ts), raw(&self.tokens), raw(&self.cost)] {
            f.write_all(part).unwrap();
            f.write_all(&[0u8; 8][..(8 - part.len() % 8) % 8]).unwrap();
        }
    }
}

/// A clustered store, in memory or in a mapped file.
#[derive(Clone, Copy)]
struct ClusteredView<'a> {
    ts: &'a [i64],
    tokens: &'a [u32],
    cost: &'a [u32],
    starts: &'a [i64],
    runs: &'a [usize],
}

impl<'a> ClusteredView<'a> {
    fn mapped(map: &'a Mmap) -> ClusteredView<'a> {
        let b = &map[..];
        let word = |at: usize| u64::from_le_bytes(b[at..at + 8].try_into().unwrap()) as usize;
        let (n, parts) = (word(0), word(8));
        let pad = |x: usize| x.div_ceil(8) * 8;
        let starts_at = 16;
        let runs_at = starts_at + (parts + 1) * 8;
        let ts_at = runs_at + (parts * SLOTS + 1) * 8;
        let tokens_at = ts_at + n * 8;
        let cost_at = tokens_at + pad(n * 4);
        assert!(cost_at + n * 4 <= b.len());
        unsafe {
            let at = |offset: usize| b.as_ptr().add(offset);
            ClusteredView {
                starts: std::slice::from_raw_parts(at(starts_at) as *const i64, parts + 1),
                runs: std::slice::from_raw_parts(at(runs_at) as *const usize, parts * SLOTS + 1),
                ts: std::slice::from_raw_parts(at(ts_at) as *const i64, n),
                tokens: std::slice::from_raw_parts(at(tokens_at) as *const u32, n),
                cost: std::slice::from_raw_parts(at(cost_at) as *const u32, n),
            }
        }
    }

    /// The state of one partition for `ts >= cutoff`.
    fn partition(&self, p: usize, cutoff: i64) -> State {
        let mut s = State::ZERO;
        for k in 0..SLOTS {
            let (mut from, to) = (self.runs[p * SLOTS + k], self.runs[p * SLOTS + k + 1]);
            if self.starts[p] < cutoff {
                // The cutoff is inside this partition. Each run is in time order.
                from += self.ts[from..to].partition_point(|&t| t < cutoff);
            }
            s.tokens[k] = sum(&self.tokens[from..to]);
            s.cost[k] = sum(&self.cost[from..to]);
            s.events[k] = (to - from) as u64;
        }
        s
    }

    /// The partitions that end after the cutoff. The others are not read.
    fn live(&self, cutoff: i64) -> std::ops::Range<usize> {
        self.starts[1..].partition_point(|&end| end <= cutoff)..self.starts.len() - 1
    }

    fn state(&self, cutoff: i64) -> State {
        self.live(cutoff).fold(State::ZERO, |s, p| s.add(&self.partition(p, cutoff)))
    }

    fn state_parallel(&self, cutoff: i64) -> State {
        self.live(cutoff).into_par_iter().map(|p| self.partition(p, cutoff)).reduce(|| State::ZERO, |a, b| a.add(&b))
    }
}

/// A clustered store with 16-bit numbers, for data where each value fits.
/// Half the bytes to read. A store would pick the width for each column, or
/// for each run, when it writes.
struct Narrow<'a> {
    wide: &'a Clustered,
    tokens: Vec<u16>,
    cost: Vec<u16>,
}

/// A block of 65,536 values of 16 bits can not overflow a 32-bit sum, so the
/// inner loop adds 8 values with one instruction.
fn sum16(v: &[u16]) -> u64 {
    v.chunks(1 << 16).map(|c| c.iter().map(|&x| x as u32).sum::<u32>() as u64).sum()
}

impl<'a> Narrow<'a> {
    /// `None` when a value needs more than 16 bits.
    fn new(wide: &'a Clustered) -> Option<Narrow<'a>> {
        let narrow = |v: &[u32]| v.iter().map(|&x| u16::try_from(x).ok()).collect::<Option<Vec<u16>>>();
        Some(Narrow { wide, tokens: narrow(&wide.tokens)?, cost: narrow(&wide.cost)? })
    }

    fn bytes(&self) -> usize {
        self.tokens.len() * 12 + self.wide.runs.len() * 8 + self.wide.starts.len() * 8
    }

    fn partition(&self, p: usize, cutoff: i64) -> State {
        let w = self.wide;
        let mut s = State::ZERO;
        for k in 0..SLOTS {
            let (mut from, to) = (w.runs[p * SLOTS + k], w.runs[p * SLOTS + k + 1]);
            if w.starts[p] < cutoff {
                from += w.ts[from..to].partition_point(|&t| t < cutoff);
            }
            s.add_run(k as u8, sum16(&self.tokens[from..to]), sum16(&self.cost[from..to]), (to - from) as u64);
        }
        s
    }

    fn state(&self, cutoff: i64) -> State {
        self.wide.view().live(cutoff).fold(State::ZERO, |s, p| s.add(&self.partition(p, cutoff)))
    }

    fn state_parallel(&self, cutoff: i64) -> State {
        let live = self.wide.view().live(cutoff);
        live.into_par_iter().map(|p| self.partition(p, cutoff)).reduce(|| State::ZERO, |a, b| a.add(&b))
    }
}

/// Running sums. For each kind: the time of each event, in order, and the sum
/// of tokens and of cost over all events of that kind before it. The sums of
/// a time window are then two lookups and a subtraction for each kind. Exact
/// for any window, and a new event is three appends.
pub struct Running {
    ts: [Vec<i64>; SLOTS],
    tokens: [Vec<u64>; SLOTS],
    cost: [Vec<u64>; SLOTS],
}

impl Running {
    pub fn new() -> Running {
        Running {
            ts: std::array::from_fn(|_| Vec::new()),
            tokens: std::array::from_fn(|_| vec![0]),
            cost: std::array::from_fn(|_| vec![0]),
        }
    }

    /// Events must come in time order.
    #[inline]
    pub fn push(&mut self, ts: i64, kind: u8, tokens: u32, cost: u32) {
        let k = (kind & 15) as usize;
        self.ts[k].push(ts);
        let t = *self.tokens[k].last().unwrap() + tokens as u64;
        self.tokens[k].push(t);
        let c = *self.cost[k].last().unwrap() + cost as u64;
        self.cost[k].push(c);
    }

    pub fn of(c: &Columns) -> Running {
        let mut r = Running::new();
        for i in 0..c.ts.len() {
            r.push(c.ts[i], c.kind[i], c.tokens[i], c.cost[i]);
        }
        r
    }

    fn bytes(&self) -> usize {
        self.ts.iter().map(|v| v.len() * 24 + 16).sum()
    }

    /// The state of the events with `from <= ts < to`.
    pub fn window(&self, from: i64, to: i64) -> State {
        let mut s = State::ZERO;
        for k in 0..SLOTS {
            let a = self.ts[k].partition_point(|&t| t < from);
            let b = a + self.ts[k][a..].partition_point(|&t| t < to);
            s.add_run(k as u8, self.tokens[k][b] - self.tokens[k][a], self.cost[k][b] - self.cost[k][a], (b - a) as u64);
        }
        s
    }
}

fn map_file(path: &Path) -> Mmap {
    unsafe { Mmap::map(&File::open(path).unwrap()).unwrap() }
}

/// What the SQL text asks for, after the parse.
#[derive(Debug, PartialEq)]
struct Plan {
    cutoff: i64,
}

/// Parse the SQL text and check that it is a query this store can answer from
/// its sums: `kind`, `SUM(tokens)`, `SUM(cost)` and `COUNT(*)` for each kind of
/// `events`, with a lower limit on `ts`. Any other query gets `None`, and a
/// full store would give it to a general engine.
fn plan(sql: &str) -> Option<Plan> {
    use sqlparser::ast::{BinaryOperator, Expr, GroupByExpr, SelectItem, SetExpr, Statement};
    let mut statements = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, sql).ok()?;
    let Statement::Query(query) = statements.pop()? else { return None };
    let SetExpr::Select(select) = *query.body else { return None };
    if select.from.len() != 1 || select.from[0].to_string() != "events" {
        return None;
    }
    let GroupByExpr::Expressions(group, _) = &select.group_by else { return None };
    if group.len() != 1 || group[0].to_string() != "kind" {
        return None;
    }
    let wanted = ["kind", "SUM(tokens)", "SUM(cost)", "COUNT(*)"];
    for (item, want) in select.projection.iter().zip(wanted) {
        let expr = match item {
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
            _ => return None,
        };
        if !expr.to_string().eq_ignore_ascii_case(want) {
            return None;
        }
    }
    if select.projection.len() != wanted.len() {
        return None;
    }
    let Some(Expr::BinaryOp { left, op: BinaryOperator::GtEq, right }) = &select.selection else { return None };
    if left.to_string() != "ts" {
        return None;
    }
    Some(Plan { cutoff: right.to_string().parse().ok()? })
}

/// A column file, mapped. No byte is copied or decoded.
struct Mapped(Mmap);

impl Mapped {
    fn open(path: &Path) -> Mapped {
        Mapped(unsafe { Mmap::map(&File::open(path).unwrap()).unwrap() })
    }
    fn view(&self) -> View<'_> {
        let b = &self.0[..];
        let n = u64::from_le_bytes(b[..8].try_into().unwrap()) as usize;
        let pad = |x: usize| x.div_ceil(8) * 8;
        let ts_at = 8;
        let issue_at = ts_at + n * 8;
        let tokens_at = issue_at + pad(n * 4);
        let cost_at = tokens_at + pad(n * 4);
        let kind_at = cost_at + pad(n * 4);
        unsafe {
            View {
                ts: std::slice::from_raw_parts(b.as_ptr().add(ts_at) as *const i64, n),
                tokens: std::slice::from_raw_parts(b.as_ptr().add(tokens_at) as *const u32, n),
                cost: std::slice::from_raw_parts(b.as_ptr().add(cost_at) as *const u32, n),
                kind: &b[kind_at..kind_at + n],
            }
        }
    }
}

fn typed_query(lf: LazyFrame, cutoff: i64) -> DataFrame {
    lf.filter(col("ts").gt_eq(lit(cutoff)))
        .group_by([col("kind")])
        .agg([
            col("tokens").cast(DataType::UInt64).sum(),
            col("cost").cast(DataType::UInt64).sum(),
            len().alias("events"),
        ])
        .collect()
        .unwrap()
}

fn write_parquet(df: &DataFrame, path: &Path, compression: ParquetCompression, row_group: usize) {
    ParquetWriter::new(File::create(path).unwrap())
        .with_compression(compression)
        .with_row_group_size(Some(row_group))
        .finish(&mut df.clone())
        .unwrap();
}

/// The right answer, for the checks in other modules.
pub fn expected(history: &[Event], delta: &[Event], cutoff: i64) -> Answer {
    let s = Columns::new(history).view().since(cutoff).state().add(&Columns::new(delta).view().since(cutoff).state());
    answer(&s, &name_order())
}

/// Fold new events into a stored state, and find one issue by its key.
pub fn side_sections(history: &[Event], delta: &[Event], ids: &[String]) {
    let old = Columns::new(history).view().state();
    let new = Columns::new(delta);
    let fold = || {
        let mut s = old;
        for i in 0..new.kind.len() {
            s.push(new.kind[i], new.tokens[i], new.cost[i]);
        }
        s
    };
    assert_eq!(fold(), old.add(&new.view().state()));
    let (us, _) = measure(100, fold);
    println!("\nIncremental state update, our events, one `push` for each event:\n");
    println!("| | |\n|---|---:|");
    println!("| New events | {} |", delta.len());
    println!("| Update latency | {us:.2} µs |");
    println!("| Events for each second | {:.0} |", delta.len() as f64 / us * 1e6);
    println!("| State bytes | {} |", std::mem::size_of::<State>());
    println!("| Scan of the history | not needed |");

    let mut running = Running::of(&Columns::new(history));
    let (lens, t0) = (running.ts.clone().map(|v| v.len()), std::time::Instant::now());
    let rounds = 100;
    for _ in 0..rounds {
        for i in 0..new.kind.len() {
            running.push(new.ts[i], new.kind[i], new.tokens[i], new.cost[i]);
        }
        // Take the new events off again, so that each round does the same work.
        for k in 0..SLOTS {
            running.ts[k].truncate(lens[k]);
            running.tokens[k].truncate(lens[k] + 1);
            running.cost[k].truncate(lens[k] + 1);
        }
    }
    let us = t0.elapsed().as_nanos() as f64 / 1000.0 / rounds as f64;
    println!("\nThe same 10,000 events into the running sums (24 bytes for each event): {us:.2} µs.");

    // Find an issue by its 36-character key. The value is the position of the issue.
    let frame = df!("id" => ids, "at" => (0..ids.len() as u32).collect::<Vec<_>>()).unwrap();
    let map: std::collections::HashMap<&str, u32> = ids.iter().enumerate().map(|(i, s)| (s.as_str(), i as u32)).collect();
    let mut rng = crate::Rng(42);
    let probes: Vec<usize> = (0..1000).map(|_| rng.below(ids.len())).collect();
    let scan = |i: usize| {
        let hit = frame.clone().lazy().filter(col("id").eq(lit(ids[i].as_str()))).collect().unwrap();
        hit.column("at").unwrap().u32().unwrap().get(0).unwrap()
    };
    // The keys start with a counter, so the list is in order as made.
    let sorted = |i: usize| ids.binary_search_by(|x| x.as_str().cmp(ids[i].as_str())).unwrap() as u32;
    let hashed = |i: usize| map[ids[i].as_str()];
    // An event holds the position of its issue, not the key. No search is left:
    // the lookup is one read of the row at that position.
    let direct = |i: usize| ids[i].len() as u32;
    for &i in &probes[..50] {
        assert!(scan(i) == i as u32 && sorted(i) == i as u32 && hashed(i) == i as u32);
    }
    let run = |f: &dyn Fn(usize) -> u32| {
        let mut n = 0;
        measure(probes.len(), || {
            n = (n + 1) % probes.len();
            f(std::hint::black_box(probes[n]))
        })
        .0 * 1000.0
    };
    let (a, b, c, d) = (run(&scan), run(&sorted), run(&hashed), run(&direct));
    println!("\nPoint lookup, one issue of {} by its key:\n", ids.len());
    println!("| Method | Median ns | Speedup |\n|---|---:|---:|");
    println!("| DataFrame filter | {a:.0} | 1.00x |");
    println!("| Sorted binary search | {b:.1} | {:.2}x |", a / b);
    println!("| Hash map | {c:.1} | {:.2}x |", a / c);
    println!("| Direct offset (the event holds the position) | {d:.1} | {:.2}x |", a / d);
}

pub fn ladder(history: &[Event], delta: &[Event], cutoff: i64, bucket: i64, dir: &Path) -> Vec<Row> {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir).unwrap();
    let order = name_order();
    let order = &order[..];

    let old = Columns::new(history);
    let new = Columns::new(delta);
    let full = Columns::new(&[history, delta].concat());
    let frame = full.frame();
    let clustered = Clustered::new(&full, bucket);
    let clustered_path = dir.join("events.clustered");
    let old_clustered_path = dir.join("history.clustered");
    clustered.write(&clustered_path);
    Clustered::new(&old, bucket).write(&old_clustered_path);
    let old_frame = old.frame();

    let columns_path = dir.join("events.columns");
    let old_columns_path = dir.join("history.columns");
    full.write(&columns_path);
    old.write(&old_columns_path);
    let ipc = dir.join("events.arrow");
    IpcWriter::new(File::create(&ipc).unwrap()).finish(&mut frame.clone()).unwrap();
    let parquets = [
        ("zstd", ParquetCompression::Zstd(None)),
        ("lz4", ParquetCompression::Lz4Raw),
        ("no compression", ParquetCompression::Uncompressed),
    ];
    for (name, c) in parquets {
        write_parquet(&frame, &dir.join(format!("events-{name}.parquet")), c, 122_880);
    }
    let old_parquet = dir.join("history.parquet");
    write_parquet(&old_frame, &old_parquet, ParquetCompression::Uncompressed, 122_880);

    let pq_time = dir.join("events-by-time.parquet");
    let pq_kind = dir.join("events-by-kind.parquet");
    let old_pq_kind = dir.join("history-by-kind.parquet");
    crate::pq::write(&pq_time, &full.groups(122_880));
    let kinds = clustered.kinds();
    crate::pq::write(&pq_kind, &clustered.groups(&kinds));
    let old_clustered = Clustered::new(&old, bucket);
    let old_kinds = old_clustered.kinds();
    crate::pq::write(&old_pq_kind, &old_clustered.groups(&old_kinds));

    let old_state = old.view().since(cutoff).state();
    let new_state = new.view().since(cutoff).state();
    let expected = answer(&old_state.add(&new_state), order);
    let stored = Arc::new(expected.clone());
    let kept = Mapped::open(&columns_path);

    let sql = format!(
        "SELECT kind, SUM(CAST(tokens AS BIGINT)) AS tokens, SUM(CAST(cost AS BIGINT)) AS cost, \
         COUNT(*) AS events FROM events WHERE ts >= {cutoff} GROUP BY kind"
    );

    if std::env::var("EXPLAIN").is_ok() {
        let mut ctx = SQLContext::new();
        ctx.register("events", frame.clone().lazy());
        eprintln!("SQL:\n{}", ctx.execute(&sql).unwrap().explain(true).unwrap());
        let native = frame.clone().lazy().filter(col("ts").gt_eq(lit(cutoff))).group_by([col("kind")]).agg([
            col("tokens").cast(DataType::UInt64).sum(),
            col("cost").cast(DataType::UInt64).sum(),
            len().alias("events"),
        ]);
        eprintln!("native:\n{}", native.explain(true).unwrap());
    }
    let mut rows = Vec::new();
    let mut add = |name: &str, bytes: usize, iters: usize, f: &dyn Fn() -> Answer| {
        assert_eq!(f(), expected, "{name}: wrong result");
        let (median_us, p95_us) = measure(iters, f);
        eprintln!("  completed: {name}");
        rows.push(Row { name: name.into(), median_us, p95_us, bytes });
    };

    for (name, _) in parquets {
        let path = dir.join(format!("events-{name}.parquet"));
        add(&format!("02 Parquet, typed, {name} + Polars"), path_size(&path), 1, &|| {
            let lf = LazyFrame::scan_parquet(plref(&path), Default::default()).unwrap();
            answer_of_frame(&typed_query(lf, cutoff), order)
        });
    }
    for (name, path, by_kind) in [("rows in time order", &pq_time, false), ("rows by partition and kind", &pq_kind, true)] {
        for (threads, parallel) in [("1 thread", false), ("all cores", true)] {
            add(&format!("02 Parquet, 4 columns, {name}, own reader, {threads}"), path_size(path), 1, &|| {
                answer(&crate::pq::state(&crate::pq::map(path), cutoff, by_kind, parallel), order)
            });
        }
    }
    add("03 Arrow IPC, typed, no compression + Polars", path_size(&ipc), 1, &|| {
        let lf = LazyFrame::scan_ipc(plref(&ipc), Default::default(), Default::default()).unwrap();
        answer_of_frame(&typed_query(lf, cutoff), order)
    });
    add("03 Column file, mapped in the call + loop, 1 thread", path_size(&columns_path), 1, &|| {
        answer(&Mapped::open(&columns_path).view().since(cutoff).state(), order)
    });
    add("03 Column file, mapped in the call + loop, all cores", path_size(&columns_path), 1, &|| {
        answer(&Mapped::open(&columns_path).view().since(cutoff).state_parallel(), order)
    });
    add("03 Column file, kept mapped + loop, all cores", path_size(&columns_path), 1, &|| {
        answer(&kept.view().since(cutoff).state_parallel(), order)
    });
    add("04 RAM, typed + Polars SQL", frame.estimated_size(), 1, &|| {
        let mut ctx = SQLContext::new();
        ctx.register("events", frame.clone().lazy());
        answer_of_frame(&ctx.execute(&sql).unwrap().collect().unwrap(), order)
    });
    let sql_text = format!(
        "SELECT kind, SUM(tokens) AS tokens, SUM(cost) AS cost, COUNT(*) AS events \
         FROM events WHERE ts >= {cutoff} GROUP BY kind ORDER BY kind"
    );
    assert_eq!(plan(&sql_text), Some(Plan { cutoff }));
    assert_eq!(plan("SELECT actor, COUNT(*) FROM events GROUP BY actor"), None);
    add("04 RAM, SQL text parsed in the call + clustered sums, 1 thread", clustered.bytes(), 1, &|| {
        answer(&clustered.state(plan(&sql_text).unwrap().cutoff), order)
    });
    add("04 RAM, SQL text parsed in the call + clustered sums, all cores", clustered.bytes(), 1, &|| {
        answer(&clustered.state_parallel(plan(&sql_text).unwrap().cutoff), order)
    });
    // Wide sums need no cast in the SQL text.
    let wide = frame
        .clone()
        .lazy()
        .with_columns([col("tokens").cast(DataType::Int64), col("cost").cast(DataType::Int64)])
        .collect()
        .unwrap();
    let sql_wide = format!(
        "SELECT kind, SUM(tokens) AS tokens, SUM(cost) AS cost, COUNT(*) AS events \
         FROM events WHERE ts >= {cutoff} GROUP BY kind"
    );
    add("04 RAM, typed, 64-bit numbers + Polars SQL", wide.estimated_size(), 1, &|| {
        let mut ctx = SQLContext::new();
        ctx.register("events", wide.clone().lazy());
        answer_of_frame(&ctx.execute(&sql_wide).unwrap().collect().unwrap(), order)
    });
    add("05 RAM, typed + Polars native", frame.estimated_size(), 1, &|| {
        answer_of_frame(&typed_query(frame.clone().lazy(), cutoff), order)
    });
    add("05 RAM, arrays + loop, 1 thread", full.bytes(), 1, &|| answer(&full.view().since(cutoff).state(), order));
    add("05 RAM, arrays + loop, all cores", full.bytes(), 1, &|| {
        answer(&full.view().since(cutoff).state_parallel(), order)
    });
    add("05 RAM, clustered by kind + sums, 1 thread", clustered.bytes(), 1, &|| answer(&clustered.state(cutoff), order));
    add("05 RAM, clustered by kind + sums, all cores", clustered.bytes(), 1, &|| {
        answer(&clustered.state_parallel(cutoff), order)
    });
    let narrow = Narrow::new(&clustered).expect("a value needs more than 16 bits");
    add("05 RAM, clustered, 16-bit numbers + sums, 1 thread", narrow.bytes(), 1, &|| answer(&narrow.state(cutoff), order));
    add("05 RAM, clustered, 16-bit numbers + sums, all cores", narrow.bytes(), 1, &|| {
        answer(&narrow.state_parallel(cutoff), order)
    });
    add("06 Parquet, typed + Polars, and RAM delta + loop", path_size(&old_parquet) + new.bytes(), 1, &|| {
        let lf = LazyFrame::scan_parquet(plref(&old_parquet), Default::default()).unwrap();
        let mut s = new.view().since(cutoff).state();
        let df = typed_query(lf, cutoff);
        let u = |name: &str| df.column(name).unwrap().cast(&DataType::UInt64).unwrap();
        let (kind, tokens, cost, events) = (u("kind"), u("tokens"), u("cost"), u("events"));
        for i in 0..df.height() {
            let k = kind.u64().unwrap().get(i).unwrap() as usize;
            s.tokens[k] += tokens.u64().unwrap().get(i).unwrap();
            s.cost[k] += cost.u64().unwrap().get(i).unwrap();
            s.events[k] += events.u64().unwrap().get(i).unwrap();
        }
        answer(&s, order)
    });
    add("06 Parquet, rows by partition and kind, own reader, and RAM delta + loop", path_size(&old_pq_kind) + new.bytes(), 1, &|| {
        let s = crate::pq::state(&crate::pq::map(&old_pq_kind), cutoff, true, true);
        answer(&s.add(&new.view().since(cutoff).state()), order)
    });
    add("06 Column file, mapped in the call, and RAM delta + loop", path_size(&old_columns_path) + new.bytes(), 1, &|| {
        let s = Mapped::open(&old_columns_path).view().since(cutoff).state_parallel();
        answer(&s.add(&new.view().since(cutoff).state()), order)
    });
    add("06 Clustered file, mapped in the call, and RAM delta + loop", path_size(&old_clustered_path) + new.bytes(), 1, &|| {
        let s = ClusteredView::mapped(&map_file(&old_clustered_path)).state_parallel(cutoff);
        answer(&s.add(&new.view().since(cutoff).state()), order)
    });
    // The file holds 13 partitions. The query needs 9, and the pages of the
    // other 4 are never read.
    add("07 Clustered file, mapped in the call + sums, 1 thread", path_size(&clustered_path), 1, &|| {
        answer(&ClusteredView::mapped(&map_file(&clustered_path)).state(cutoff), order)
    });
    add("07 Clustered file, mapped in the call + sums, all cores", path_size(&clustered_path), 1, &|| {
        answer(&ClusteredView::mapped(&map_file(&clustered_path)).state_parallel(cutoff), order)
    });
    let kept_clustered = map_file(&clustered_path);
    add("07 Clustered file, kept mapped + sums, 1 thread", path_size(&clustered_path), 1, &|| {
        answer(&ClusteredView::mapped(&kept_clustered).state(cutoff), order)
    });
    add("07 Clustered file, kept mapped + sums, all cores", path_size(&clustered_path), 1, &|| {
        answer(&ClusteredView::mapped(&kept_clustered).state_parallel(cutoff), order)
    });
    add("08 Stored state of the history + loop over the delta", 384 + new.bytes(), 100, &|| {
        answer(&old_state.add(&new.view().since(cutoff).state()), order)
    });
    add("09 Stored state of the history + stored state of the delta", 768, 10_000, &|| {
        answer(&old_state.add(&new_state), order)
    });
    // Not one stored answer: a structure that answers each window. Check it
    // against a scan on windows that start and end at no partition edge.
    let running = Running::of(&full);
    let mut rng = crate::Rng(9);
    let (first, last) = (full.ts[0], *full.ts.last().unwrap());
    for _ in 0..200 {
        let a = first + rng.below((last - first) as usize) as i64;
        let b = a + rng.below((last - a) as usize + 1) as i64;
        let (i, j) = (full.ts.partition_point(|&t| t < a), full.ts.partition_point(|&t| t < b));
        assert_eq!(running.window(a, b), State::of(&full.kind[i..j], &full.tokens[i..j], &full.cost[i..j]));
    }
    add("09 Running sums for each kind: any time window, exact", running.bytes(), 1000, &|| {
        answer(&running.window(std::hint::black_box(cutoff), i64::MAX), order)
    });
    add("10 Stored result", 384, 100_000, &|| (*stored).clone());
    rows
}
