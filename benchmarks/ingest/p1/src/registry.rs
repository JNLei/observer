//! Opt-in durable attempt registry for the synthetic sink (P1 S6e).
//!
//! One row per delivery attempt, in the sink's own database, so a terminal
//! state and the deliveries it describes share one transaction. Every
//! transition is guarded by `state = 'open'`: SQLite decides the single winner
//! between commit and abort, not task cancellation. Rows are never pruned: a
//! forgotten commit would later be fenced as `refused` and delivered twice.

use anyhow::{bail, Context, Result};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::fs::File;
use std::path::Path;

/// Most IDs accepted in one `resolve`, so the reply stays below the consumer's
/// 64 KiB line limit.
pub const MAX_RESOLVE_IDS: usize = 512;

const REGISTRY_SQL: &str = "CREATE TABLE attempt_registry (
    one INTEGER PRIMARY KEY CHECK (one = 1),
    registry_id TEXT NOT NULL CHECK (length(registry_id) = 32),
    legacy_fenced INTEGER NOT NULL DEFAULT 0 CHECK (legacy_fenced IN (0, 1))
)";
const ATTEMPTS_SQL: &str = "CREATE TABLE attempts (
    id TEXT PRIMARY KEY NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('open', 'committed', 'aborted', 'refused')),
    started_ns INTEGER NOT NULL,
    terminal_ns INTEGER,
    http_status INTEGER,
    rejected INTEGER,
    CHECK ((state = 'open') = (terminal_ns IS NULL)),
    CHECK ((state = 'committed') = (rejected IS NOT NULL))
)";

/// A database failure. `Commit` means COMMIT itself failed, so what is durable
/// is unknown and the caller must stop giving evidence until a restart.
#[derive(Debug)]
pub enum DbError {
    Statement(String),
    Commit(String),
}

impl std::fmt::Display for DbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DbError::Statement(e) => write!(f, "statement failed: {e}"),
            DbError::Commit(e) => write!(f, "commit failed: {e}"),
        }
    }
}

/// Registry key: a canonical `<epoch:016x>-<counter>` wire ID, or the sink's
/// own `legacy:<hex>` key for a header-less request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttemptKey(String);

impl AttemptKey {
    /// Accept only the canonical form, so one attempt cannot have two keys.
    pub fn parse(s: &str) -> Option<AttemptKey> {
        let (epoch, counter) = s.split_once('-')?;
        let hex = epoch.len() == 16
            && epoch
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        let value: u64 = counter.parse().ok()?;
        (hex && value.to_string() == counter).then(|| AttemptKey(s.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Open,
    Committed { rejected: u64 },
    Aborted,
    Refused,
}

impl State {
    pub fn wire(self) -> String {
        match self {
            State::Open => "open".to_string(),
            State::Committed { rejected } => format!("committed:{rejected}"),
            State::Aborted => "aborted".to_string(),
            State::Refused => "refused".to_string(),
        }
    }
}

/// How an attempt ended without a commit.
#[derive(Clone, Copy, Debug)]
pub enum End {
    Aborted,
    Refused(u16),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Registration {
    Registered,
    Existing(State),
}

fn tables(conn: &Connection) -> rusqlite::Result<Vec<(String, String)>> {
    conn.prepare(
        "SELECT name, sql FROM sqlite_master
         WHERE type = 'table' AND name IN ('attempt_registry', 'attempts') ORDER BY name",
    )?
    .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
    .collect()
}

/// Whether any part of a registry exists. An untracked store checks this inside
/// its own write transaction, which orders it against [`open`] creating one.
pub fn exists(conn: &Connection) -> rusqlite::Result<bool> {
    Ok(!tables(conn)?.is_empty())
}

/// Check the database before anything is written. Returns whether a valid
/// registry exists. Fails closed on a partial or altered registry, and on a
/// registry database opened without the registry: that would process fenced
/// attempts untracked.
pub fn preflight(conn: &Connection, enabled: bool) -> Result<bool> {
    let found = tables(conn)?;
    if found.is_empty() {
        return Ok(false);
    }
    if !enabled {
        bail!("sink database has an attempt registry; start it with --attempt-registry");
    }
    let expected = [
        ("attempt_registry".to_string(), REGISTRY_SQL.to_string()),
        ("attempts".to_string(), ATTEMPTS_SQL.to_string()),
    ];
    if found != expected {
        bail!("sink database has a partial or altered attempt registry");
    }
    registry_id(conn)?;
    Ok(true)
}

fn registry_id(conn: &Connection) -> Result<String> {
    let id: String = conn
        .query_row(
            "SELECT registry_id FROM attempt_registry WHERE one = 1",
            [],
            |r| r.get(0),
        )
        .context("reading attempt registry id")?;
    if id.len() != 32 || !id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        bail!("attempt registry id is invalid");
    }
    Ok(id)
}

/// Take the single-process lock for this database. The kernel releases it when
/// the process dies, so a crash never leaves it stale.
pub fn lock(db: &Path) -> Result<File> {
    let mut path = std::fs::canonicalize(db)?.into_os_string();
    path.push(".attempt-registry.lock");
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)?;
    file.try_lock()
        .context("another sink process owns this attempt registry")?;
    Ok(file)
}

/// Create the registry if `exists` is false, then abort every attempt left open
/// by the previous process. The caller holds [`lock`] and serves no socket yet.
pub fn open(conn: &mut Connection, exists: bool, now_ns: i64) -> Result<String> {
    write(conn, |tx| {
        if !exists {
            tx.execute_batch(&format!("{REGISTRY_SQL};{ATTEMPTS_SQL};"))?;
            tx.execute(
                "INSERT INTO attempt_registry(one, registry_id) VALUES (1, lower(hex(randomblob(16))))",
                [],
            )?;
        }
        tx.execute(
            "UPDATE attempts SET state = 'aborted', terminal_ns = ?1 WHERE state = 'open'",
            [now_ns],
        )
    })
    .map_err(|e| anyhow::anyhow!("opening attempt registry: {e}"))?;
    registry_id(conn)
}

/// Run `f` in one immediate transaction. An `Err` from `f` rolls back.
pub fn write<T>(
    conn: &mut Connection,
    f: impl FnOnce(&Transaction<'_>) -> rusqlite::Result<T>,
) -> Result<T, DbError> {
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(|e| DbError::Statement(e.to_string()))?;
    let value = f(&tx).map_err(|e| DbError::Statement(e.to_string()))?;
    tx.commit().map_err(|e| DbError::Commit(e.to_string()))?;
    Ok(value)
}

pub fn state(conn: &Connection, key: &AttemptKey) -> rusqlite::Result<Option<State>> {
    conn.query_row(
        "SELECT state, rejected FROM attempts WHERE id = ?1",
        [key.as_str()],
        |r| {
            let state: String = r.get(0)?;
            Ok(match state.as_str() {
                "open" => State::Open,
                "committed" => State::Committed {
                    rejected: r.get::<_, i64>(1)? as u64,
                },
                "aborted" => State::Aborted,
                // The column CHECK admits no other value.
                _ => State::Refused,
            })
        },
    )
    .optional()
}

/// Register an arriving attempt. A fenced ID already has a `refused` row, so
/// registration and the fence check are the same insert.
pub fn register(
    conn: &mut Connection,
    key: &AttemptKey,
    now_ns: i64,
) -> Result<Registration, DbError> {
    write(conn, |tx| {
        let inserted = tx.execute(
            "INSERT INTO attempts(id, state, started_ns) VALUES (?1, 'open', ?2)
             ON CONFLICT(id) DO NOTHING",
            params![key.as_str(), now_ns],
        )?;
        if inserted == 1 {
            return Ok(Registration::Registered);
        }
        state(tx, key)?
            .map(Registration::Existing)
            .ok_or(rusqlite::Error::QueryReturnedNoRows)
    })
}

/// Register header-less work, or return `None` once it has been fenced.
pub fn register_legacy(conn: &mut Connection, now_ns: i64) -> Result<Option<AttemptKey>, DbError> {
    write(conn, |tx| {
        tx.query_row(
            "INSERT INTO attempts(id, state, started_ns)
             SELECT 'legacy:' || lower(hex(randomblob(16))), 'open', ?1
             FROM attempt_registry WHERE legacy_fenced = 0
             RETURNING id",
            [now_ns],
            |r| r.get(0).map(AttemptKey),
        )
        .optional()
    })
}

/// `open -> committed`, inside the caller's delivery transaction. `false` means
/// the attempt already ended and the caller must roll everything back.
pub fn commit_in(
    tx: &Transaction<'_>,
    key: &AttemptKey,
    rejected: usize,
    now_ns: i64,
) -> rusqlite::Result<bool> {
    let changed = tx.execute(
        "UPDATE attempts SET state = 'committed', terminal_ns = ?2, rejected = ?3
         WHERE id = ?1 AND state = 'open'",
        params![key.as_str(), now_ns, rejected as i64],
    )?;
    Ok(changed == 1)
}

/// `open -> aborted | refused`. `false` means another transition already won.
pub fn terminate(
    conn: &mut Connection,
    key: &AttemptKey,
    end: End,
    now_ns: i64,
) -> Result<bool, DbError> {
    let (state, status) = match end {
        End::Aborted => ("aborted", None),
        End::Refused(code) => ("refused", Some(code)),
    };
    write(conn, |tx| {
        let changed = tx.execute(
            "UPDATE attempts SET state = ?2, terminal_ns = ?3, http_status = ?4
             WHERE id = ?1 AND state = 'open'",
            params![key.as_str(), state, now_ns, status],
        )?;
        Ok(changed == 1)
    })
}

/// Report each attempt, fencing the unknown ones as `refused` first. The caller
/// may answer only after this returns, when the fence is durable.
pub fn resolve(
    conn: &mut Connection,
    keys: &[AttemptKey],
    now_ns: i64,
) -> Result<Vec<State>, DbError> {
    write(conn, |tx| {
        let mut states = Vec::with_capacity(keys.len());
        for key in keys {
            tx.execute(
                "INSERT INTO attempts(id, state, started_ns, terminal_ns)
                 VALUES (?1, 'refused', ?2, ?2) ON CONFLICT(id) DO NOTHING",
                params![key.as_str(), now_ns],
            )?;
            states.push(state(tx, key)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?);
        }
        Ok(states)
    })
}

/// Permanently refuse later header-less work and count what is still open.
pub fn fence_legacy(conn: &mut Connection) -> Result<u64, DbError> {
    write(conn, |tx| {
        tx.execute("UPDATE attempt_registry SET legacy_fenced = 1", [])?;
        tx.query_row(
            "SELECT COUNT(*) FROM attempts WHERE state = 'open' AND id LIKE 'legacy:%'",
            [],
            |r| r.get::<_, i64>(0),
        )
        .map(|n| n as u64)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::Barrier;

    struct Db(PathBuf);

    impl Db {
        fn new(name: &str) -> Db {
            let dir =
                std::env::temp_dir().join(format!("p1-registry-{}-{name}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Db(dir)
        }

        fn conn(&self) -> Connection {
            let conn = Connection::open(self.0.join("sink.db")).unwrap();
            conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=OFF;")
                .unwrap();
            conn
        }

        /// Open as a (re)started sink would, returning the registry ID.
        fn start(&self) -> (Connection, String) {
            let mut conn = self.conn();
            let exists = preflight(&conn, true).unwrap();
            let id = open(&mut conn, exists, 9).unwrap();
            (conn, id)
        }
    }

    impl Drop for Db {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn key(n: u64) -> AttemptKey {
        AttemptKey::parse(&format!("{:016x}-{n}", 7)).unwrap()
    }

    fn rows(conn: &Connection) -> i64 {
        conn.query_row("SELECT COUNT(*) FROM attempts", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn t01_identity_persists_and_differs_between_databases() {
        let (a, b) = (Db::new("t01a"), Db::new("t01b"));
        let first = a.start().1;
        assert_eq!(first.len(), 32);
        assert_eq!(a.start().1, first);
        assert_ne!(b.start().1, first);
    }

    #[test]
    fn t02_partial_or_altered_registry_is_refused_unchanged() {
        for (i, sql) in [
            "DROP TABLE attempts",
            "DROP TABLE attempt_registry",
            "DELETE FROM attempt_registry",
            "UPDATE attempt_registry SET registry_id = 'ZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZZ'",
            "ALTER TABLE attempts ADD COLUMN extra TEXT",
        ]
        .into_iter()
        .enumerate()
        {
            let db = Db::new(&format!("t02-{i}"));
            let conn = db.start().0;
            conn.execute_batch(sql).unwrap();
            let before = tables(&conn).unwrap();
            assert!(preflight(&conn, true).is_err(), "{sql}");
            assert_eq!(tables(&conn).unwrap(), before);
        }
    }

    #[test]
    fn t03_register_and_fence_have_one_winner() {
        let db = Db::new("t03");
        let (mut a, _) = db.start();
        let mut b = db.conn();
        assert_eq!(
            register(&mut a, &key(1), 1).unwrap(),
            Registration::Registered
        );
        assert_eq!(resolve(&mut a, &[key(1)], 2).unwrap(), [State::Open]);
        assert_eq!(resolve(&mut a, &[key(2)], 2).unwrap(), [State::Refused]);
        assert_eq!(
            register(&mut a, &key(2), 3).unwrap(),
            Registration::Existing(State::Refused)
        );

        let barrier = Barrier::new(2);
        let (registered, fenced) = std::thread::scope(|s| {
            let r = s.spawn(|| {
                (10..210)
                    .map(|n| {
                        barrier.wait();
                        register(&mut a, &key(n), 1).unwrap()
                    })
                    .collect::<Vec<_>>()
            });
            let f = s.spawn(|| {
                (10..210)
                    .map(|n| {
                        barrier.wait();
                        resolve(&mut b, &[key(n)], 1).unwrap()[0]
                    })
                    .collect::<Vec<_>>()
            });
            (r.join().unwrap(), f.join().unwrap())
        });
        for pair in registered.into_iter().zip(fenced) {
            assert!(
                matches!(
                    pair,
                    (Registration::Registered, State::Open)
                        | (Registration::Existing(State::Refused), State::Refused)
                ),
                "{pair:?}"
            );
        }
    }

    #[test]
    fn t04_fence_survives_reopen() {
        let db = Db::new("t04");
        assert_eq!(
            resolve(&mut db.start().0, &[key(1)], 1).unwrap(),
            [State::Refused]
        );
        let mut conn = db.start().0;
        assert_eq!(state(&conn, &key(1)).unwrap(), Some(State::Refused));
        assert_eq!(
            register(&mut conn, &key(1), 2).unwrap(),
            Registration::Existing(State::Refused)
        );
    }

    #[test]
    fn t05_only_canonical_ids_parse() {
        for ok in [
            "0000000000000000-0",
            "ffffffffffffffff-18446744073709551615",
        ] {
            assert_eq!(AttemptKey::parse(ok).unwrap().as_str(), ok);
        }
        for bad in [
            "",
            "legacy",
            "-",
            "0-0",
            "000000000000000A-1",
            "0000000000000001-01",
            "0000000000000001-+1",
            "0000000000000001--1",
            "0000000000000001-",
            "0000000000000001-18446744073709551616",
            "+000000000000001-1",
            " 0000000000000001-1",
        ] {
            assert_eq!(AttemptKey::parse(bad), None, "{bad:?}");
        }
    }

    /// `commit_in` with one marker row standing in for the deliveries.
    fn store(conn: &mut Connection, n: u64) -> bool {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .unwrap();
        if !commit_in(&tx, &key(n), 0, 5).unwrap() {
            return false;
        }
        tx.execute("INSERT INTO delivered VALUES (?1)", [n as i64])
            .unwrap();
        tx.commit().unwrap();
        true
    }

    #[test]
    fn t06_commit_and_abort_race_has_one_winner() {
        let db = Db::new("t06");
        let (mut a, _) = db.start();
        a.execute_batch("CREATE TABLE delivered(n INTEGER)")
            .unwrap();
        let mut b = db.conn();
        for n in 0..200 {
            register(&mut a, &key(n), 1).unwrap();
        }
        let barrier = Barrier::new(2);
        let (stored, aborted) = std::thread::scope(|s| {
            let c = s.spawn(|| {
                (0..200)
                    .map(|n| {
                        barrier.wait();
                        store(&mut a, n)
                    })
                    .collect::<Vec<_>>()
            });
            let t = s.spawn(|| {
                (0..200)
                    .map(|n| {
                        barrier.wait();
                        terminate(&mut b, &key(n), End::Aborted, 5).unwrap()
                    })
                    .collect::<Vec<_>>()
            });
            (c.join().unwrap(), t.join().unwrap())
        });
        for (n, (stored, aborted)) in stored.into_iter().zip(aborted).enumerate() {
            assert_ne!(stored, aborted, "attempt {n}");
            let rows: i64 = b
                .query_row(
                    "SELECT COUNT(*) FROM delivered WHERE n = ?1",
                    [n as i64],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(rows == 1, stored, "attempt {n}");
        }
    }

    #[test]
    fn t09_sweep_aborts_only_open_rows_and_is_idempotent() {
        let db = Db::new("t09");
        let (mut conn, _) = db.start();
        conn.execute_batch("CREATE TABLE delivered(n INTEGER)")
            .unwrap();
        for n in 1..=4 {
            register(&mut conn, &key(n), 1).unwrap();
        }
        assert!(store(&mut conn, 2));
        terminate(&mut conn, &key(3), End::Refused(503), 2).unwrap();
        terminate(&mut conn, &key(4), End::Aborted, 2).unwrap();
        let dump = |conn: &Connection| -> Vec<(String, String, Option<i64>)> {
            conn.prepare("SELECT id, state, terminal_ns FROM attempts ORDER BY id")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap()
        };
        let mut expected = dump(&conn);
        assert_eq!(expected[0].1, "open");
        (expected[0].1, expected[0].2) = ("aborted".to_string(), Some(9));
        assert_eq!(dump(&db.start().0), expected);
        assert_eq!(dump(&db.start().0), expected);
    }

    /// Even if a second process bypassed the lock and swept a live attempt, the
    /// live process could no longer commit it.
    #[test]
    fn swept_live_attempt_can_never_commit() {
        let db = Db::new("live-sweep");
        let (mut live, _) = db.start();
        live.execute_batch("CREATE TABLE delivered(n INTEGER)")
            .unwrap();
        register(&mut live, &key(1), 1).unwrap();
        let _second = db.start();
        assert!(!store(&mut live, 1));
        assert_eq!(state(&live, &key(1)).unwrap(), Some(State::Aborted));
    }

    #[test]
    fn t15_legacy_fence_survives_reopen() {
        let db = Db::new("t15");
        let (mut conn, _) = db.start();
        assert!(register_legacy(&mut conn, 1).unwrap().is_some());
        assert_eq!(fence_legacy(&mut conn).unwrap(), 1);
        assert_eq!(register_legacy(&mut conn, 2).unwrap(), None);
        let mut conn = db.start().0;
        assert_eq!(register_legacy(&mut conn, 3).unwrap(), None);
        assert_eq!(fence_legacy(&mut conn).unwrap(), 0);
        assert_eq!(rows(&conn), 1);
    }
}
