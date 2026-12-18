//! The same query in SQLite, from a plain scan to a stored result.

use std::fs;
use std::path::Path;

use rusqlite::{params, Connection};

use crate::fast::Answer;
use crate::{measure, path_size, Event, Row, KINDS, TOOLS};

fn kind_name(name: &str) -> &'static str {
    KINDS.iter().copied().find(|k| *k == name).unwrap()
}

fn open(path: &Path) -> Connection {
    let c = Connection::open(path).unwrap();
    c.pragma_update(None, "journal_mode", "WAL").unwrap();
    c.pragma_update(None, "synchronous", "NORMAL").unwrap();
    c.pragma_update(None, "cache_size", -262144).unwrap();
    c
}

const SCHEMA: &str = "
  -- The table of `main.rs`.
  CREATE TABLE events (
    seq INTEGER PRIMARY KEY, ts INTEGER, tool TEXT, kind TEXT, actor TEXT,
    issue_id TEXT, tokens INTEGER, cost_micros INTEGER) STRICT;
  -- The same events with integer codes for the names.
  CREATE TABLE events_typed (
    seq INTEGER PRIMARY KEY, ts INTEGER, tool INTEGER, kind INTEGER, actor INTEGER,
    issue INTEGER, tokens INTEGER, cost INTEGER) STRICT;
  CREATE TABLE kinds (kind INTEGER PRIMARY KEY, name TEXT) STRICT;
  -- One row for each partition and kind. A trigger keeps it current.
  CREATE TABLE summary (
    part INTEGER, kind TEXT, tokens INTEGER, cost INTEGER, events INTEGER,
    PRIMARY KEY (part, kind)) STRICT, WITHOUT ROWID;
  -- The result of the query, stored.
  CREATE TABLE result (kind TEXT PRIMARY KEY, tokens INTEGER, cost INTEGER, events INTEGER) STRICT, WITHOUT ROWID;
";

fn insert(c: &Connection, events: &[Event], ids: &[String]) {
    let mut plain = c.prepare_cached("INSERT INTO events VALUES (NULL,?,?,?,?,?,?,?)").unwrap();
    let mut typed = c.prepare_cached("INSERT INTO events_typed VALUES (NULL,?,?,?,?,?,?,?)").unwrap();
    for e in events {
        plain
            .execute(params![
                e.ts, TOOLS[e.tool as usize], KINDS[e.kind as usize], format!("agent_{}", e.actor),
                ids[e.issue as usize], e.tokens, e.cost_micros
            ])
            .unwrap();
        typed.execute(params![e.ts, e.tool, e.kind, e.actor, e.issue, e.tokens, e.cost_micros]).unwrap();
    }
}

pub fn ladder(
    history: &[Event],
    delta: &[Event],
    ids: &[String],
    cutoff: i64,
    bucket: i64,
    dir: &Path,
    expected: &Answer,
) -> Vec<Row> {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir).unwrap();
    let path = dir.join("events.sqlite3");
    let mut c = open(&path);
    c.execute_batch(SCHEMA).unwrap();
    c.execute_batch(&format!(
        "CREATE TRIGGER events_summary AFTER INSERT ON events BEGIN
           INSERT INTO summary VALUES (new.ts / {bucket}, new.kind, new.tokens, new.cost_micros, 1)
           ON CONFLICT DO UPDATE SET tokens = tokens + excluded.tokens, cost = cost + excluded.cost,
             events = events + 1;
         END;"
    ))
    .unwrap();
    let tx = c.transaction().unwrap();
    for (i, k) in KINDS.iter().enumerate() {
        tx.execute("INSERT INTO kinds VALUES (?,?)", params![i as i64, k]).unwrap();
    }
    insert(&tx, history, ids);
    insert(&tx, delta, ids);
    tx.commit().unwrap();

    let scan = "SELECT kind, SUM(tokens), SUM(cost_micros), COUNT(*) FROM events
                WHERE ts >= ?1 GROUP BY kind ORDER BY kind";
    let typed = "SELECT name, SUM(tokens), SUM(cost), COUNT(*) FROM events_typed JOIN kinds USING (kind)
                 WHERE ts >= ?1 GROUP BY kind ORDER BY name";
    let summary = "SELECT kind, SUM(tokens), SUM(cost), SUM(events) FROM summary
                   WHERE part >= ?1 GROUP BY kind ORDER BY kind";
    let result = "SELECT kind, tokens, cost, events FROM result ORDER BY kind";

    let run = |sql: &str, arg: Option<i64>| -> Answer {
        let mut q = c.prepare_cached(sql).unwrap();
        let row = |r: &rusqlite::Row| {
            Ok((kind_name(r.get_ref(0)?.as_str()?), r.get::<_, i64>(1)? as u64, r.get::<_, i64>(2)? as u64, r.get::<_, i64>(3)? as u64))
        };
        match arg {
            Some(a) => q.query_map([a], row).unwrap().map(Result::unwrap).collect(),
            None => q.query_map([], row).unwrap().map(Result::unwrap).collect(),
        }
    };

    let mut rows = Vec::new();
    let mut add = |name: &str, iters: usize, f: &dyn Fn() -> Answer| {
        assert_eq!(&f(), expected, "{name}: wrong result");
        let (median_us, p95_us) = measure(iters, f);
        eprintln!("  completed: {name}");
        rows.push(Row { name: name.into(), median_us, p95_us, bytes: path_size(&path) });
    };

    add("SQLite, table as today, scan", 1, &|| run(scan, Some(cutoff)));
    // The index starts with `kind`, so the rows of a group come out together and
    // SQLite needs no sort. It finds the time range inside each kind (a skip scan).
    // An index that starts with `ts` gives no gain: 231 ms against 249 ms.
    c.execute_batch("CREATE INDEX events_cover ON events (kind, ts, tokens, cost_micros); ANALYZE;").unwrap();
    add("SQLite, table as today, covering index (kind, ts)", 1, &|| run(scan, Some(cutoff)));
    add("SQLite, integer codes, scan", 1, &|| run(typed, Some(cutoff)));
    c.execute_batch("CREATE INDEX typed_cover ON events_typed (kind, ts, tokens, cost); ANALYZE;").unwrap();
    add("SQLite, integer codes, covering index (kind, ts)", 1, &|| run(typed, Some(cutoff)));
    add("SQLite, summary table kept by a trigger", 100, &|| run(summary, Some(cutoff / bucket)));
    c.execute("INSERT INTO result SELECT kind, SUM(tokens), SUM(cost), SUM(events) FROM summary WHERE part >= ? GROUP BY kind", [cutoff / bucket]).unwrap();
    add("SQLite, stored result table", 1000, &|| run(result, None));

    // The cost to keep the summary current: 10,000 inserts in one transaction.
    let more: Vec<Event> = delta.iter().map(|e| Event { ts: e.ts + 10_000 * 250, ..*e }).collect();
    let mut bulk = |name: &str, with_trigger: bool| {
        let mut samples: Vec<f64> = (0..crate::RUNS)
            .map(|_| {
                let tx = c.unchecked_transaction().unwrap();
                let t = std::time::Instant::now();
                {
                    let mut q = tx.prepare_cached("INSERT INTO events VALUES (NULL,?,?,?,?,?,?,?)").unwrap();
                    for e in &more {
                        q.execute(params![
                            e.ts, TOOLS[e.tool as usize], KINDS[e.kind as usize], "agent_0",
                            ids[e.issue as usize], e.tokens, e.cost_micros
                        ])
                        .unwrap();
                    }
                }
                let us = t.elapsed().as_nanos() as f64 / 1000.0;
                tx.rollback().unwrap();
                us
            })
            .collect();
        samples.sort_by(|a, b| a.total_cmp(b));
        let _ = with_trigger;
        rows.push(Row { name: name.into(), median_us: samples[samples.len() / 2], p95_us: samples[samples.len() * 95 / 100 - 1], bytes: 0 });
    };
    bulk("SQLite, insert 10,000 events, summary trigger on (not a query)", true);
    c.execute_batch("DROP TRIGGER events_summary").unwrap();
    bulk("SQLite, insert 10,000 events, no trigger (not a query)", false);
    rows
}
