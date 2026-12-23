//! Attempt registry tests against the real `p1-bench sink` process: restart,
//! SIGKILL, startup guards and CLI validation. Loopback and temporary files only.

#[allow(dead_code)]
#[path = "../src/record.rs"]
mod record;
#[allow(dead_code)]
#[path = "../src/wire.rs"]
mod wire;

use rusqlite::{Connection, OpenFlags};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(20);
/// Longest wait for a first acknowledgement on a busy host.
const PROGRESS: Duration = Duration::from_secs(60);
const REGISTRY: &[&str] = &["--attempt-registry", "--max-handle-ms", "60000"];

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir = std::env::temp_dir().join(format!("p1-attempts-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }

    fn db(&self) -> PathBuf {
        self.0.join("sink.db")
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A sink process, killed and reaped on drop.
struct Sink {
    child: Child,
    data: SocketAddr,
    control: SocketAddr,
    /// Its `SINK_READY` line, once `start_with` has read it.
    ready: String,
}

impl Drop for Sink {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_addr() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn spawn(db: &Path, mode: &str, flags: &[&str]) -> Sink {
    spawn_at(db, mode, flags, free_addr(), free_addr())
}

fn spawn_at(db: &Path, mode: &str, flags: &[&str], data: SocketAddr, control: SocketAddr) -> Sink {
    let child = Command::new(env!("CARGO_BIN_EXE_p1-bench"))
        .args(["sink", "--run", "run", "--mode", mode, "--db"])
        .arg(db)
        .args(["--listen", &data.to_string()])
        .args(["--control", &control.to_string()])
        .args(flags)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    Sink {
        child,
        data,
        control,
        ready: String::new(),
    }
}

impl Sink {
    /// Start a sink and wait for its own ready line, so another process on a
    /// reused port is never mistaken for it. A lost port race exits; try again.
    fn start(db: &Path, mode: &str) -> Sink {
        Sink::start_with(db, mode, REGISTRY)
    }

    fn start_with(db: &Path, mode: &str, flags: &[&str]) -> Sink {
        for _ in 0..5 {
            let mut sink = spawn(db, mode, flags);
            let stdout = sink.child.stdout.take().unwrap();
            let (tx, rx) = std::sync::mpsc::channel();
            let reader = std::thread::spawn(move || {
                let mut line = String::new();
                let _ = BufReader::new(stdout).read_line(&mut line);
                let _ = tx.send(line);
            });
            let line = rx.recv_timeout(WAIT).expect("sink never ready");
            reader.join().unwrap();
            if line.starts_with("SINK_READY") {
                sink.ready = line;
                return sink;
            }
            let reason = sink.refused();
            assert!(reason.contains("Address already in use"), "{reason}");
        }
        panic!("no free ports");
    }

    /// Wait for a process that refuses to start and return its reason.
    fn refused(mut self) -> String {
        let deadline = Instant::now() + WAIT;
        let status = loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                break status;
            }
            assert!(Instant::now() < deadline, "sink kept running");
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(!status.success());
        let mut reason = String::new();
        let mut stderr = self.child.stderr.take().unwrap();
        stderr.read_to_string(&mut reason).unwrap();
        reason
    }

    fn ctl(&self, line: &str) -> String {
        let mut s = TcpStream::connect(self.control).unwrap();
        s.set_read_timeout(Some(WAIT)).unwrap();
        s.write_all(format!("{line}\n").as_bytes()).unwrap();
        s.shutdown(std::net::Shutdown::Write).unwrap();
        let mut out = String::new();
        s.read_to_string(&mut out).unwrap();
        out
    }

    fn send(&self, n: u64) -> std::io::Result<TcpStream> {
        send(self.data, n)
    }

    fn post(&self, n: u64) -> Option<u16> {
        status(self.send(n).unwrap())
    }
}

/// Send attempt `n` carrying exactly one record with sequence `n`.
fn send(data: SocketAddr, n: u64) -> std::io::Result<TcpStream> {
    send_bytes(
        data,
        &request(&format!("X-Observer-Attempt: {}\r\n", id(n)), n),
    )
}

fn send_bytes(data: SocketAddr, bytes: &[u8]) -> std::io::Result<TcpStream> {
    let mut s = TcpStream::connect(data)?;
    s.set_read_timeout(Some(WAIT))?;
    s.write_all(bytes)?;
    Ok(s)
}

fn request(headers: &str, seq: u64) -> Vec<u8> {
    let body = wire::encode_logs_request(vec![record::gen_log(1, "a", seq, "run")]);
    let mut out = format!(
        "POST /v1/logs HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
         Content-Type: application/x-protobuf\r\nContent-Length: {}\r\n{headers}\r\n",
        body.len()
    )
    .into_bytes();
    out.extend(body);
    out
}

fn status(mut s: TcpStream) -> Option<u16> {
    let mut out = Vec::new();
    if let Err(e) = s.read_to_end(&mut out) {
        let timed_out = matches!(
            e.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        );
        assert!(!timed_out, "no reply and no close within the bound");
    }
    std::str::from_utf8(out.get(9..12)?).ok()?.parse().ok()
}

fn id(n: u64) -> String {
    format!("{:016x}-{n}", 0xabcu64)
}

fn answer(n: u64, state: &str) -> String {
    format!("{{\"{}\":\"{state}\"}}\n", id(n))
}

fn strings(db: &Path, sql: &str) -> Vec<String> {
    let conn = Connection::open_with_flags(db, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut stmt = conn.prepare(sql).unwrap();
    let rows = stmt.query_map([], |r| r.get(0)).unwrap();
    rows.collect::<Result<_, _>>().unwrap()
}

fn wait_open(db: &Path, n: u64) {
    let sql = format!(
        "SELECT id FROM attempts WHERE state = 'open' AND id = '{}'",
        id(n)
    );
    let deadline = Instant::now() + WAIT;
    while strings(db, &sql).is_empty() {
        assert!(Instant::now() < deadline, "attempt {n} never open");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn t20_sigkill_with_open_attempt_then_restart() {
    let dir = Dir::new("t20");
    let sink = Sink::start(&dir.db(), "hang");
    let hello = sink.ctl("hello");
    let held = sink.send(1).unwrap();
    wait_open(&dir.db(), 1);
    assert_eq!(sink.ctl("resolve legacy"), "{\"open\":0}\n");
    drop(sink); // SIGKILL and reap
    assert_eq!(status(held), None);

    let sink = Sink::start(&dir.db(), "ok");
    assert_eq!(sink.ctl("hello"), hello);
    assert_eq!(
        sink.ctl(&format!("resolve {}", id(1))),
        answer(1, "aborted")
    );
    assert!(strings(&dir.db(), "SELECT content FROM deliveries").is_empty());
    assert_eq!(sink.post(1), Some(503));
    assert_eq!(sink.post(2), Some(200));
    assert_eq!(
        strings(&dir.db(), "SELECT content FROM deliveries").len(),
        1
    );
}

/// 20 seeded SIGKILLs while four clients send, on one growing database. The
/// seeded pause starts at the round's first acknowledgement, so a slow disk
/// delays the kill instead of leaving nothing to check.
#[test]
fn t21_seeded_sigkills_keep_attempts_and_deliveries_equal() {
    let dir = Dir::new("t21");
    let next = AtomicU64::new(1);
    let mut acknowledged = BTreeSet::new();
    let mut refused = BTreeSet::new();
    let mut seed = 0x5eed_u64;
    for round in 0..20 {
        let sink = Sink::start(&dir.db(), "ok");
        let data = sink.data;
        let stop = AtomicBool::new(false);
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let pause = Duration::from_micros(20_000 + (seed >> 33) % 100_000);
        let (progress, first_ack) = std::sync::mpsc::channel();
        let (progressed, replies) = std::thread::scope(|s| {
            let clients: Vec<_> = (0..4)
                .map(|_| {
                    let progress = progress.clone();
                    let (stop, next) = (&stop, &next);
                    s.spawn(move || {
                        let mut seen = Vec::new();
                        while !stop.load(Ordering::SeqCst) {
                            let n = next.fetch_add(1, Ordering::SeqCst);
                            let reply = send(data, n).ok().and_then(status);
                            if reply == Some(200) {
                                let _ = progress.send(());
                            }
                            seen.push((n, reply));
                        }
                        seen
                    })
                })
                .collect();
            // Without progress, still kill, stop and join before failing: the
            // scope would otherwise wait for its clients forever.
            let progressed = first_ack.recv_timeout(PROGRESS).is_ok();
            if progressed {
                std::thread::sleep(pause);
            }
            drop(sink);
            stop.store(true, Ordering::SeqCst);
            let replies: Vec<(u64, Option<u16>)> = clients
                .into_iter()
                .flat_map(|c| c.join().unwrap())
                .collect();
            (progressed, replies)
        });
        assert!(progressed, "round {round}: nothing acknowledged");
        for (n, reply) in replies {
            match reply {
                Some(200) => acknowledged.insert(n),
                Some(_) => refused.insert(n),
                None => continue,
            };
        }

        let sink = Sink::start(&dir.db(), "ok");
        let open = "SELECT id FROM attempts WHERE state = 'open'";
        assert!(strings(&dir.db(), open).is_empty(), "round {round}");
        let committed = strings(
            &dir.db(),
            "SELECT substr(id, 18) FROM attempts WHERE state = 'committed' ORDER BY 1",
        );
        let delivered = strings(
            &dir.db(),
            "SELECT CAST(seq AS TEXT) FROM deliveries ORDER BY 1",
        );
        assert_eq!(committed, delivered, "round {round}");
        let committed: BTreeSet<u64> = committed.iter().map(|n| n.parse().unwrap()).collect();
        assert!(acknowledged.is_subset(&committed), "round {round}");
        assert!(refused.is_disjoint(&committed), "round {round}");
        drop(sink);
    }
    let ended = |state: &str| {
        let sql = format!("SELECT id FROM attempts WHERE state = '{state}'");
        strings(&dir.db(), &sql).len()
    };
    println!(
        "t21: {} acknowledged, {} committed, {} aborted by the sweep",
        acknowledged.len(),
        ended("committed"),
        ended("aborted")
    );
    assert!(!acknowledged.is_empty());
}

#[test]
fn t22_startup_refuses_invalid_use_unchanged() {
    let dir = Dir::new("t22");
    let (missing, positive) = ("missing --max-handle-ms", "must be a positive integer");
    for (flags, expected) in [
        (&["--attempt-registry"][..], missing),
        (&["--max-handle-ms", "10"], "requires --attempt-registry"),
        (&["--attempt-registry", "--max-handle-ms"], missing),
        (&["--attempt-registry", "--max-handle-ms", "0"], positive),
        (&["--attempt-registry", "--max-handle-ms", "-1"], positive),
        (&["--attempt-registry", "--max-handle-ms", "x"], positive),
        (
            &["--attempt-registry=false", "--max-handle-ms", "10"],
            "takes no value",
        ),
    ] {
        let reason = spawn(&dir.db(), "ok", flags).refused();
        assert!(reason.contains(expected), "{flags:?}: {reason}");
        assert!(!dir.db().exists(), "{flags:?}");
    }
    let reason = spawn(&dir.db(), "hang", &[]).refused();
    assert!(reason.contains("unknown mode hang"), "{reason}");

    let sink = Sink::start(&dir.db(), "ok");
    assert_eq!(sink.post(1), Some(200));
    drop(sink);
    let dump = "SELECT id || state || terminal_ns FROM attempts
                UNION ALL SELECT registry_id FROM attempt_registry
                UNION ALL SELECT sql FROM sqlite_master WHERE sql IS NOT NULL";
    let before = strings(&dir.db(), dump);
    let reason = spawn(&dir.db(), "ok", &[]).refused();
    assert!(
        reason.contains("start it with --attempt-registry"),
        "{reason}"
    );
    assert_eq!(strings(&dir.db(), dump), before);

    // A partial registry is refused, never regenerated.
    let conn = Connection::open(dir.db()).unwrap();
    conn.execute_batch("DROP TABLE attempt_registry").unwrap();
    let reason = spawn(&dir.db(), "ok", REGISTRY).refused();
    assert!(reason.contains("partial or altered"), "{reason}");
    assert!(strings(&dir.db(), "SELECT name FROM sqlite_master")
        .iter()
        .all(|n| n != "attempt_registry"));
}

/// A second process must not sweep the attempts of a live one.
#[test]
fn concurrent_startup_is_refused_without_a_sweep() {
    let dir = Dir::new("lock");
    let live = Sink::start(&dir.db(), "delay");
    let held = live.send(1).unwrap();
    wait_open(&dir.db(), 1);
    let reason = spawn(&dir.db(), "ok", REGISTRY).refused();
    assert!(reason.contains("another sink process"), "{reason}");
    assert_eq!(live.ctl(&format!("resolve {}", id(1))), answer(1, "open"));
    assert_eq!(status(held), Some(200));
}

/// When COMMIT itself fails the outcome is unknown: no reply and no evidence
/// until a restart, which then reports what SQLite recovered.
#[test]
fn failed_commit_stops_all_evidence_until_restart() {
    let dir = Dir::new("commit-fault");
    let sink = Sink::start(&dir.db(), "ok");
    assert_eq!(sink.post(1), Some(200));
    // A deferred foreign key passes every statement and fails only at COMMIT.
    let conn = Connection::open(dir.db()).unwrap();
    conn.execute_batch(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(p INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER fault AFTER INSERT ON deliveries
         BEGIN INSERT INTO child VALUES (1); END;",
    )
    .unwrap();
    assert_eq!(sink.post(2), None);
    conn.execute_batch("DROP TRIGGER fault").unwrap();
    for line in ["hello".to_string(), format!("resolve {}", id(2))] {
        assert!(sink.ctl(&line).starts_with("error="), "{line}");
    }
    assert_eq!(sink.post(3), None);
    drop(sink);

    let sink = Sink::start(&dir.db(), "ok");
    let ask = |n, state| {
        assert_eq!(sink.ctl(&format!("resolve {}", id(n))), answer(n, state));
    };
    ask(1, "committed:0");
    ask(2, "aborted");
    ask(3, "refused");
    assert_eq!(
        strings(&dir.db(), "SELECT content FROM deliveries").len(),
        1
    );
}

/// Everything stored, as `(deliveries, rejections)`.
fn stored(db: &Path) -> (usize, usize) {
    (
        strings(db, "SELECT content FROM deliveries").len(),
        strings(db, "SELECT tenant FROM rejections").len(),
    )
}

const FLAG_OFF: &[&str] = &["--reject-modulus", "2"];

/// A header-less and a headered request, each once with a record this sink
/// accepts (odd sequence) and once with one it rejects (even).
fn untracked_requests() -> Vec<Vec<u8>> {
    let headered = format!("X-Observer-Attempt: {}\r\n", id(2));
    ["", &headered]
        .into_iter()
        .flat_map(|headers| [request(headers, 1), request(headers, 2)])
        .collect()
}

/// Send each request up to its last byte: it cannot be stored before
/// [`finish`], however slow the host is.
fn hold(sink: &Sink) -> Vec<(TcpStream, u8)> {
    untracked_requests()
        .iter()
        .map(|bytes| {
            let (last, rest) = bytes.split_last().unwrap();
            (send_bytes(sink.data, rest).unwrap(), *last)
        })
        .collect()
}

fn finish(held: Vec<(TcpStream, u8)>) -> Vec<Option<u16>> {
    held.into_iter()
        .map(|(mut s, last)| {
            s.write_all(&[last]).unwrap();
            status(s)
        })
        .collect()
}

/// A flag-off sink that is already running must stop storing once a registry
/// exists, because the registry reports its work as ended or never seen.
#[test]
fn registry_activation_stops_a_running_flag_off_sink() {
    let dir = Dir::new("activation");
    let old = Sink::start_with(&dir.db(), "partial", FLAG_OFF);
    assert_eq!(finish(hold(&old)), [Some(200); 4]);
    assert_eq!(stored(&dir.db()), (2, 2));

    let held = hold(&old);
    let new = Sink::start(&dir.db(), "ok");
    assert_eq!(new.ctl("resolve legacy"), "{\"open\":0}\n");
    let ask = format!("resolve {}", id(2));
    assert_eq!(new.ctl(&ask), answer(2, "refused"));
    assert_eq!(finish(held), [Some(503); 4]);
    assert_eq!(finish(hold(&old)), [Some(503); 4]);
    assert_eq!(stored(&dir.db()), (2, 2));
    assert_eq!(new.ctl(&ask), answer(2, "refused"));

    assert_eq!(new.post(3), Some(200));
    assert_eq!(stored(&dir.db()), (3, 2));
}

/// The same when the activating process creates the registry and then fails to
/// bind the ports the old sink still holds.
#[test]
fn failed_activation_still_stops_a_running_flag_off_sink() {
    let dir = Dir::new("activation-bind");
    let old = Sink::start_with(&dir.db(), "partial", FLAG_OFF);
    assert_eq!(finish(hold(&old)), [Some(200); 4]);

    let held = hold(&old);
    let reason = spawn_at(&dir.db(), "ok", REGISTRY, old.data, old.control).refused();
    assert!(reason.contains("Address already in use"), "{reason}");
    assert_eq!(finish(held), [Some(503); 4]);
    assert_eq!(finish(hold(&old)), [Some(503); 4]);
    assert_eq!(stored(&dir.db()), (2, 2));
    drop(old);

    let new = Sink::start(&dir.db(), "ok");
    assert_eq!(new.post(3), Some(200));
    assert_eq!(stored(&dir.db()), (3, 2));
}

#[test]
fn r11_routes_need_trusted_stamps_and_take_no_value() {
    let dir = Dir::new("routes-cli");
    let value = "takes no value";
    for (flags, expected) in [
        (&["--routes"][..], "--routes requires --trust-stamps"),
        (&["--routes", "on", "--trust-stamps"], value),
        (&["--routes=true", "--trust-stamps"], value),
        (&["--routes=", "--trust-stamps"], value),
    ] {
        let reason = spawn(&dir.db(), "ok", flags).refused();
        assert!(reason.contains(expected), "{flags:?}: {reason}");
        assert!(!dir.db().exists(), "{flags:?}");
    }
    let sink = Sink::start_with(&dir.db(), "ok", &["--trust-stamps", "--routes"]);
    assert_eq!(
        sink.ctl("route add x a logs * always 429"),
        "route=added x\n"
    );
    assert!(sink.ctl("routes").starts_with("{\"overflow\":0,"));
}

#[test]
fn a8_arrivals_need_trusted_stamps_and_take_no_value() {
    let dir = Dir::new("arrivals-cli");
    let value = "takes no value";
    for (flags, expected) in [
        (&["--arrivals"][..], "--arrivals requires --trust-stamps"),
        (&["--arrivals", "on", "--trust-stamps"], value),
        (&["--arrivals=true", "--trust-stamps"], value),
        (&["--arrivals=", "--trust-stamps"], value),
    ] {
        let reason = spawn(&dir.db(), "ok", flags).refused();
        assert!(reason.contains(expected), "{flags:?}: {reason}");
        assert!(!dir.db().exists(), "{flags:?}");
    }
    let sink = Sink::start_with(&dir.db(), "ok", &["--trust-stamps", "--arrivals"]);
    assert_eq!(sink.ctl("arrivals"), "{\"failed\":0,\"rows\":0}\n");
    assert!(
        sink.ready.trim_end().ends_with(" mode=ok arrivals=on"),
        "{}",
        sink.ready
    );
    drop(sink);
    let unarmed = Sink::start_with(&dir.db(), "ok", &["--trust-stamps"]);
    assert!(unarmed.ready.ends_with(" mode=ok\n"), "{}", unarmed.ready);
}
