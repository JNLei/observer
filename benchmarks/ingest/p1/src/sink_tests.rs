//! In-process tests of the attempt registry's request and control paths.
//! `LONG` attempts never reach their deadline and `SHORT` ones are forced to it.
//! A few tests need an attempt to be seen open within its 1-2 s of work.

use super::*;
use opentelemetry_proto::tonic::common::v1::{any_value::Value, AnyValue, KeyValue};

const RUN: &str = "run";
const LONG: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(50);
const WAIT: Duration = Duration::from_secs(20);

struct Rig {
    sink: Arc<Sink>,
    data: SocketAddr,
    control: SocketAddr,
    dir: PathBuf,
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Rig {
    async fn new(name: &str, mode: &str, max_handle: Option<Duration>) -> Rig {
        Rig::limited(name, mode, max_handle, MAX_CONNECTIONS).await
    }

    async fn limited(name: &str, mode: &str, max_handle: Option<Duration>, limit: usize) -> Rig {
        Rig::start(name, mode, max_handle, limit, None).await
    }

    /// `tokens` are the arm A3 tokens of tenants `a` and `b`.
    async fn start(
        name: &str,
        mode: &str,
        max_handle: Option<Duration>,
        limit: usize,
        tokens: Option<[&str; 2]>,
    ) -> Rig {
        let dir = std::env::temp_dir().join(format!("p1-sink-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let sink = open_sink(SinkArgs {
            db: dir.join("sink.db"),
            listen: String::new(),
            control: String::new(),
            mode: mode.to_string(),
            run: RUN.to_string(),
            tenant_a: tokens.map(|t| t[0].to_string()),
            tenant_b: tokens.map(|t| t[1].to_string()),
            reject_modulus: 2,
            trust_stamps: false,
            attempt_registry: max_handle,
        })
        .unwrap();
        let data = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let control = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rig = Rig {
            sink: sink.clone(),
            data: data.local_addr().unwrap(),
            control: control.local_addr().unwrap(),
            dir,
        };
        tokio::spawn(serve_control(control, sink.clone()));
        tokio::spawn(serve_data(data, sink, limit));
        rig
    }

    /// Run SQL from another connection, as an external fault injector.
    fn sql(&self, sql: &str) {
        let db = Connection::open(self.dir.join("sink.db")).unwrap();
        db.execute_batch(sql).unwrap();
    }

    fn count(&self, table: &str) -> i64 {
        let db = Connection::open(self.dir.join("sink.db")).unwrap();
        db.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    }

    /// Send control lines on one connection and return the raw reply bytes.
    async fn ctl(&self, lines: &str) -> String {
        let work = async {
            let mut s = TcpStream::connect(self.control).await.unwrap();
            s.write_all(lines.as_bytes()).await.unwrap();
            s.shutdown().await.unwrap();
            read_all(&mut s).await
        };
        timeout(WAIT, work).await.expect("control reply")
    }

    async fn state(&self, n: u64) -> String {
        let reply = self.ctl(&format!("resolve {}\n", id(n))).await;
        let json: serde_json::Value = serde_json::from_str(&reply).expect(&reply);
        json[id(n)].as_str().unwrap().to_string()
    }

    async fn until(&self, n: u64, state: &str) {
        let deadline = Instant::now() + WAIT;
        while self.state(n).await != state {
            assert!(Instant::now() < deadline, "attempt {n} never {state}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Wait for a row without `resolve`, which would fence an unknown ID.
    async fn until_open(&self, rows: i64) {
        let deadline = Instant::now() + WAIT;
        while self.count("attempts WHERE state = 'open'") != rows {
            assert!(Instant::now() < deadline, "never {rows} open attempts");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Send one request; `None` means the connection closed with no bytes.
    async fn post(&self, headers: &str, body: &[u8]) -> Option<u16> {
        let mut s = self.send(headers, body).await;
        status(&mut s).await
    }

    async fn send(&self, headers: &str, body: &[u8]) -> TcpStream {
        self.raw(&head(headers, body.len()), body).await
    }

    async fn raw(&self, head: &[u8], body: &[u8]) -> TcpStream {
        let mut s = TcpStream::connect(self.data).await.unwrap();
        s.write_all(head).await.unwrap();
        s.write_all(body).await.unwrap();
        s
    }
}

async fn read_all(s: &mut TcpStream) -> String {
    use tokio::io::AsyncReadExt;
    let mut out = Vec::new();
    // A reset is also "no more bytes".
    let _ = s.read_to_end(&mut out).await;
    String::from_utf8_lossy(&out).into_owned()
}

async fn status(s: &mut TcpStream) -> Option<u16> {
    let reply = timeout(WAIT, read_all(s)).await.expect("bounded reply");
    (!reply.is_empty()).then(|| reply[9..12].parse().unwrap())
}

fn head(headers: &str, len: usize) -> Vec<u8> {
    format!(
        "POST /v1/logs HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
         Content-Type: {PROTO}\r\nContent-Length: {len}\r\n{headers}\r\n"
    )
    .into_bytes()
}

fn id(n: u64) -> String {
    format!("{:016x}-{n}", 0xabcu64)
}

fn attempt(n: u64) -> String {
    format!("X-Observer-Attempt: {}\r\n", id(n))
}

fn logs(run: &str, seqs: &[u64]) -> Vec<u8> {
    wire::encode_logs_request(
        seqs.iter()
            .map(|s| record::gen_log(1, "a", *s, run))
            .collect(),
    )
}

/// One delivery for calling [`commit`] directly.
fn delivery(seq: u64) -> [Delivery; 1] {
    [Delivery {
        tenant: "a".into(),
        signal: "logs".into(),
        seq,
        run: RUN.into(),
        record_id: None,
        content: "{}".into(),
    }]
}

#[tokio::test(flavor = "multi_thread")]
async fn t05_resolve_checks_every_id_before_fencing_any() {
    let rig = Rig::new("t05", "ok", Some(LONG)).await;
    let many: Vec<String> = (0..=registry::MAX_RESOLVE_IDS as u64).map(id).collect();
    for line in [
        format!("resolve {} bad", id(1)),
        format!("resolve {} {}", id(1), id(2).to_uppercase()),
        format!("resolve {}", many.join(" ")),
        "resolve".to_string(),
        "hello there".to_string(),
    ] {
        let reply = rig.ctl(&format!("{line}\n")).await;
        assert!(reply.starts_with("error="), "{reply}");
        assert_eq!(reply.matches('\n').count(), 1);
    }
    assert_eq!(rig.count("attempts"), 0);
    let full = rig.ctl(&format!("resolve {}\n", many[1..].join(" "))).await;
    assert!(full.len() < 1 << 16);
    assert_eq!(
        rig.count("attempts WHERE state = 'refused'"),
        registry::MAX_RESOLVE_IDS as i64
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn t06_store_checks_the_attempt_in_both_orders() {
    let rig = Rig::new("t06", "ok", Some(LONG)).await;
    let (first, second) = (
        AttemptKey::parse(&id(1)).unwrap(),
        AttemptKey::parse(&id(2)).unwrap(),
    );
    let rejection = || {
        [Rejection {
            tenant: "a".into(),
            signal: "logs".into(),
            seq: 2,
        }]
    };
    for key in [&first, &second] {
        rig.sink
            .tracked(|db| registry::register(db, key, 1))
            .unwrap();
    }
    let abort = |key: &AttemptKey| {
        rig.sink
            .tracked(|db| registry::terminate(db, key, End::Aborted, 2))
            .unwrap()
    };
    assert!(abort(&first));
    assert!(commit(&delivery(1), &rejection(), 1, &rig.sink, Some(&first)).is_err());
    assert_eq!((rig.count("deliveries"), rig.count("rejections")), (0, 0));
    assert!(commit(&delivery(1), &rejection(), 1, &rig.sink, Some(&second)).is_ok());
    assert!(!abort(&second));
    assert_eq!((rig.count("deliveries"), rig.count("rejections")), (1, 1));
    assert_eq!(rig.state(2).await, "committed:1");
}

#[tokio::test(flavor = "multi_thread")]
async fn t07_failed_store_rolls_back_attempt_and_deliveries() {
    let rig = Rig::new("t07", "ok", Some(LONG)).await;
    for (n, trigger) in [
        (
            1,
            "BEFORE INSERT ON deliveries WHEN NEW.seq = 2 AND (SELECT COUNT(*) FROM deliveries) = 1",
        ),
        (2, "BEFORE UPDATE ON attempts WHEN NEW.state = 'committed'"),
    ] {
        rig.sql(&format!(
            "CREATE TRIGGER fault {trigger} BEGIN SELECT RAISE(ABORT, 'injected'); END"
        ));
        let reply = rig.post(&attempt(n), &logs(RUN, &[1, 2])).await;
        assert_eq!(reply, Some(503));
        assert_eq!(rig.state(n).await, "refused");
        assert_eq!(rig.count("deliveries"), 0);
        rig.sql("DROP TRIGGER fault");
    }
    assert_eq!(rig.post(&attempt(3), &logs(RUN, &[1, 2])).await, Some(200));
    assert_eq!(rig.count("deliveries"), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn t08_refusal_is_not_sent_until_it_is_stored() {
    let rig = Rig::new("t08", "503", Some(LONG)).await;
    rig.sql(
        "CREATE TRIGGER fault BEFORE UPDATE ON attempts
         BEGIN SELECT RAISE(ABORT, 'injected'); END",
    );
    assert_eq!(rig.post(&attempt(1), &logs(RUN, &[1])).await, None);
    assert_eq!(rig.state(1).await, "open");
    rig.sql("DROP TRIGGER fault");
    rig.until(1, "aborted").await;
    assert_eq!(rig.count("deliveries"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn t10_lost_reply_shapes() {
    let rig = Rig::new("t10", "commit_then_drop_reply", Some(LONG)).await;
    assert_eq!(rig.post(&attempt(1), &logs(RUN, &[1])).await, None);
    assert_eq!(rig.state(1).await, "committed:0");
    assert_eq!(rig.count("deliveries"), 1);

    for mode in ["hang", "block", "delay"] {
        let rig = Rig::new(&format!("t10-{mode}"), mode, Some(SHORT)).await;
        for headers in [attempt(1), String::new()] {
            assert_eq!(rig.post(&headers, &logs(RUN, &[1])).await, None, "{mode}");
        }
        assert_eq!(rig.state(1).await, "aborted", "{mode}");
        assert_eq!(rig.count("attempts WHERE state = 'aborted'"), 2);
        assert_eq!(rig.count("deliveries"), 0, "{mode}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn t11_disconnect_neither_cancels_nor_ends_work() {
    let rig = Rig::new("t11", "hang", Some(Duration::from_secs(1))).await;
    let stream = rig.send(&attempt(1), &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    drop(stream);
    assert_eq!(rig.state(1).await, "open");
    rig.until(1, "aborted").await;
    assert_eq!(rig.count("deliveries"), 0);

    let rig = Rig::new("t11-delay", "delay", Some(LONG)).await;
    let stream = rig.send(&attempt(1), &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    drop(stream);
    assert_eq!(rig.state(1).await, "open");
    rig.until(1, "committed:0").await;
    assert_eq!(rig.count("deliveries"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn t12_late_arrival_is_refused_after_the_fence() {
    let rig = Rig::new("t12", "ok", Some(LONG)).await;
    let body = logs(RUN, &[1]);
    let (early, late) = body.split_at(body.len() / 2);
    let mut s = TcpStream::connect(rig.data).await.unwrap();
    s.write_all(&head(&attempt(1), body.len())).await.unwrap();
    s.write_all(early).await.unwrap();
    assert_eq!(rig.state(1).await, "refused");
    s.write_all(late).await.unwrap();
    assert_eq!(status(&mut s).await, Some(503));
    assert_eq!(rig.count("deliveries"), 0);
    assert_eq!(rig.state(1).await, "refused");
}

#[tokio::test(flavor = "multi_thread")]
async fn t13_duplicate_never_speaks_for_the_original() {
    let rig = Rig::new("t13", "delay", Some(LONG)).await;
    let body = logs(RUN, &[1]);
    let mut original = rig.send(&attempt(1), &body).await;
    rig.until_open(1).await;
    assert_eq!(rig.post(&attempt(1), &body).await, None);
    assert_eq!(rig.state(1).await, "open");
    assert_eq!(status(&mut original).await, Some(200));
    assert_eq!(rig.post(&attempt(1), &body).await, None);
    assert_eq!(rig.count("deliveries"), 1);

    let rig = Rig::new("t13-ended", "hang", Some(SHORT)).await;
    assert_eq!(rig.post(&attempt(1), &body).await, None);
    assert_eq!(rig.ctl("mode ok\n").await, "mode=ok\n");
    assert_eq!(rig.post(&attempt(1), &body).await, Some(503));
    assert_eq!(rig.state(1).await, "aborted");
    assert_eq!(rig.count("deliveries"), 0);
}

/// A request that fails before it is registered must not speak for a running
/// attempt with the same ID either.
#[tokio::test(flavor = "multi_thread")]
async fn t13_rejected_duplicate_never_speaks_for_the_original() {
    let rig = Rig::new("t13-rejected", "hang", Some(LONG)).await;
    let _original = rig.send(&attempt(1), &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    for n in [1, 2] {
        let good = String::from_utf8(head(&attempt(n), 2)).unwrap();
        for (bad, code) in [
            (good.replace(PROTO, "text/plain"), 415),
            (good.replace("/v1/logs", "/v1/other"), 404),
            (good.replace("Host: x", "Content-Encoding: br"), 415),
            (good.replace("Host: x", "Content-Encoding: gzip"), 400),
        ] {
            let mut s = rig.raw(bad.as_bytes(), b"xx").await;
            let expected = (n == 2).then_some(code);
            assert_eq!(status(&mut s).await, expected, "attempt {n}: {bad}");
        }
    }
    assert_eq!(rig.state(1).await, "open");
    assert_eq!(rig.state(2).await, "refused");
    rig.ctl("mode ok\n").await;
    assert_eq!(rig.post(&attempt(2), &logs(RUN, &[2])).await, Some(503));
    assert_eq!(rig.count("deliveries"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn t14_malformed_identity_is_never_legacy_work() {
    let rig = Rig::new("t14", "ok", Some(LONG)).await;
    for headers in [
        "X-Observer-Attempt: nope\r\n".to_string(),
        "X-Observer-Attempt: \r\n".to_string(),
        format!("X-Observer-Attempt: {}\r\n", id(1).to_uppercase()),
    ] {
        let reply = rig.post(&headers, &logs(RUN, &[1])).await;
        assert_eq!(reply, Some(400), "{headers}");
    }
    for headers in [attempt(1) + &attempt(1), attempt(1) + &attempt(2)] {
        assert_eq!(rig.post(&headers, &logs(RUN, &[1])).await, None);
    }
    assert_eq!((rig.count("attempts"), rig.count("deliveries")), (0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn t15_legacy_fence_waits_for_open_work() {
    let rig = Rig::new("t15", "delay", Some(LONG)).await;
    let mut held = rig.send("", &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    assert_eq!(rig.ctl("resolve legacy\n").await, "{\"open\":1}\n");
    assert_eq!(rig.post("", &logs(RUN, &[2])).await, Some(503));
    assert_eq!(status(&mut held).await, Some(200));
    assert_eq!(rig.ctl("resolve legacy\n").await, "{\"open\":0}\n");
    assert_eq!(rig.count("deliveries"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn t16_disconnected_work_keeps_its_permit() {
    let rig = Rig::limited("t16", "hang", Some(Duration::from_secs(2)), 1).await;
    let stream = rig.send(&attempt(1), &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    drop(stream);
    rig.ctl("mode ok\n").await;
    assert_eq!(rig.post(&attempt(2), &logs(RUN, &[2])).await, Some(200));
    assert_eq!(
        rig.state(1).await,
        "aborted",
        "served while work was running"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn t17_disabled_registry_changes_nothing() {
    let rig = Rig::new("t17", "ok", None).await;
    for _ in 0..2 {
        assert_eq!(rig.post(&attempt(1), &logs(RUN, &[1])).await, Some(200));
    }
    assert_eq!(
        rig.post("X-Observer-Attempt: nope\r\n", &logs(RUN, &[1]))
            .await,
        Some(200)
    );
    assert_eq!(rig.count("deliveries"), 3);
    assert_eq!(rig.count("sqlite_master WHERE type = 'table'"), 3);
    assert_eq!(
        rig.count("sqlite_master WHERE name IN ('deliveries', 'rejections', 'sqlite_sequence')"),
        3
    );
    assert_eq!(
        rig.ctl("hello\nresolve legacy\nmode hang\nmode\n").await,
        "error=unknown command hello\nerror=unknown command resolve\n\
         error=unknown mode hang\nmode=ok\n"
    );
    assert_eq!(std::fs::read_dir(&rig.dir).unwrap().count(), 3); // db, -wal, -shm
}

#[tokio::test(flavor = "multi_thread")]
async fn t18_every_reply_matches_a_stored_end() {
    let rig = Rig::new("t18", "ok", Some(LONG)).await;
    for (n, mode, run, seqs, reply, state) in [
        (1, "ok", RUN, &[1u64, 2][..], 200, "committed:0"),
        (2, "partial", RUN, &[3, 4, 5], 200, "committed:1"),
        (3, "partial", RUN, &[6], 200, "committed:1"),
        (4, "503", RUN, &[7], 503, "refused"),
        (5, "400", RUN, &[7], 400, "refused"),
        (6, "ok", "other", &[7], 403, "refused"),
    ] {
        rig.ctl(&format!("mode {mode}\n")).await;
        assert_eq!(rig.post(&attempt(n), &logs(run, seqs)).await, Some(reply));
        assert_eq!(rig.state(n).await, state, "attempt {n}");
        if reply != 200 {
            let row = format!("attempts WHERE id = '{}' AND http_status = {reply}", id(n));
            assert_eq!(rig.count(&row), 1, "attempt {n}");
        }
    }
    rig.ctl("mode ok\n").await;
    assert_eq!(rig.post(&attempt(7), b"\xff").await, Some(400));
    assert_eq!(rig.state(7).await, "refused");
    assert_eq!((rig.count("deliveries"), rig.count("rejections")), (4, 2));
}

#[tokio::test(flavor = "multi_thread")]
async fn t19_probe_bytes_match_the_consumer_contract() {
    let rig = Rig::new("t19", "ok", Some(LONG)).await;
    assert_eq!(rig.post(&attempt(1), &logs(RUN, &[1])).await, Some(200));
    let registry = &rig.sink.registry.as_ref().unwrap().id;
    assert_eq!(
        rig.ctl(&format!(
            "hello\nresolve legacy\nresolve {} {}\n",
            id(1),
            id(2)
        ))
        .await,
        format!(
            "{{\"registry\":\"{registry}\"}}\n{{\"open\":0}}\n\
             {{\"{}\":\"committed:0\",\"{}\":\"refused\"}}\n",
            id(1),
            id(2)
        )
    );
}

/// A panic inside a database call must not turn into evidence or a reply.
#[tokio::test(flavor = "multi_thread")]
async fn poisoned_database_fails_closed() {
    let rig = Rig::new("poison", "delay", Some(LONG)).await;
    let mut held = rig.send(&attempt(1), &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    let sink = rig.sink.clone();
    let poisoner = std::thread::spawn(move || {
        let _guard = sink.db.lock().unwrap();
        panic!("injected");
    });
    assert!(poisoner.join().is_err());
    assert_eq!(status(&mut held).await, None);
    assert_eq!(rig.post(&attempt(2), &logs(RUN, &[2])).await, None);
    for line in ["hello\n", "resolve legacy\n"] {
        assert!(rig.ctl(line).await.starts_with("error="));
    }
    assert_eq!(rig.count("deliveries"), 0);
    assert_eq!(rig.count("attempts WHERE state = 'open'"), 1);
}

/// Another process that bypassed the startup lock may end a live attempt. The
/// live handler must then neither commit nor reply, and must still stop.
#[tokio::test(flavor = "multi_thread")]
async fn foreign_sweep_wins_over_live_work() {
    let sweep = "UPDATE attempts SET state = 'aborted', terminal_ns = 1 WHERE state = 'open'";
    let rig = Rig::new("sweep-delay", "delay", Some(LONG)).await;
    let mut held = rig.send(&attempt(1), &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    rig.sql(sweep);
    assert_eq!(status(&mut held).await, None);
    assert_eq!(rig.count("deliveries"), 0);

    let rig = Rig::limited("sweep-hang", "hang", Some(Duration::from_secs(1)), 1).await;
    let mut held = rig.send(&attempt(1), &logs(RUN, &[1])).await;
    rig.until_open(1).await;
    rig.sql(sweep);
    rig.ctl("mode ok\n").await;
    assert_eq!(status(&mut held).await, None);
    assert_eq!(rig.post(&attempt(2), &logs(RUN, &[2])).await, Some(200));
}

/// Create a registry as another process would, on its own connection.
fn activate(rig: &Rig) {
    let mut db = Connection::open(rig.dir.join("sink.db")).unwrap();
    registry::open(&mut db, false, 1).unwrap();
}

/// Requests a flag-off sink had already received when a registry appeared.
#[tokio::test(flavor = "multi_thread")]
async fn received_untracked_work_is_not_stored_after_activation() {
    let rig = Rig::new("activate", "partial", None).await;
    let requests = [
        (String::new(), logs(RUN, &[1, 2])),
        (attempt(1), logs(RUN, &[1, 2])),
    ];
    for (headers, body) in &requests {
        assert_eq!(rig.post(headers, body).await, Some(200));
    }
    assert_eq!((rig.count("deliveries"), rig.count("rejections")), (2, 2));

    // Handlers wait for this lock after the whole request has arrived.
    let counts = rig.sink.counts.lock().await;
    let mut held = Vec::new();
    for (headers, body) in &requests {
        held.push(rig.send(headers, body).await);
    }
    activate(&rig);
    drop(counts);
    for stream in &mut held {
        assert_eq!(status(stream).await, Some(503));
    }
    assert_eq!((rig.count("deliveries"), rig.count("rejections")), (2, 2));
}

/// The check and the store are one transaction, so a registry whose creation is
/// still uncommitted when the store begins is seen, not raced.
#[tokio::test(flavor = "multi_thread")]
async fn untracked_store_is_ordered_against_registry_creation() {
    let rig = Rig::new("activate-race", "ok", None).await;
    assert!(commit(&delivery(1), &[], 1, &rig.sink, None).is_ok());
    let creator = Connection::open(rig.dir.join("sink.db")).unwrap();
    creator
        .execute_batch("BEGIN IMMEDIATE; CREATE TABLE attempt_registry(x);")
        .unwrap();
    let sink = rig.sink.clone();
    let store = std::thread::spawn(move || commit(&delivery(2), &[], 1, &sink, None));
    // Only helps a wrong implementation to fail; any interleaving is correct.
    std::thread::sleep(Duration::from_millis(300));
    creator.execute_batch("COMMIT").unwrap();
    assert!(store.join().unwrap().is_err());
    assert_eq!(rig.count("deliveries"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn untracked_store_fails_closed_when_the_registry_check_fails() {
    let rig = Rig::new("activate-error", "ok", None).await;
    let schema = |sql: &str| rig.sink.db.lock().unwrap().execute_batch(sql).unwrap();
    // An unreadable schema row breaks the check but not the prepared tables.
    schema(
        "PRAGMA writable_schema = ON;
         INSERT INTO sqlite_master VALUES ('table', 'attempts', 'attempts', 0, NULL);",
    );
    assert!(commit(&delivery(1), &[], 1, &rig.sink, None).is_err());
    schema("DELETE FROM sqlite_master WHERE name = 'attempts'; PRAGMA writable_schema = OFF;");
    assert_eq!(rig.count("deliveries"), 0);
    assert!(commit(&delivery(1), &[], 1, &rig.sink, None).is_ok());
}

/// Once a COMMIT has failed, work that was already running must not commit.
#[tokio::test(flavor = "multi_thread")]
async fn failed_commit_also_stops_work_in_flight() {
    let rig = Rig::new("latch", "ok", Some(LONG)).await;
    assert_eq!(rig.post(&attempt(1), &logs(RUN, &[1])).await, Some(200));

    let counts = rig.sink.counts.lock().await;
    let mut held = rig.send(&attempt(2), &logs(RUN, &[2])).await;
    rig.until_open(1).await;
    let failing = AttemptKey::parse(&id(3)).unwrap();
    rig.sink
        .tracked(|db| registry::register(db, &failing, 1))
        .unwrap();
    // A deferred foreign key passes every statement and fails only at COMMIT.
    rig.sql(
        "CREATE TABLE parent(id INTEGER PRIMARY KEY);
         CREATE TABLE child(p INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER fault AFTER INSERT ON deliveries
         BEGIN INSERT INTO child VALUES (1); END;",
    );
    assert!(commit(&delivery(3), &[], 1, &rig.sink, Some(&failing)).is_err());
    rig.sql("DROP TRIGGER fault");
    drop(counts);

    assert_eq!(status(&mut held).await, None);
    assert_eq!(rig.count("deliveries"), 1);
    assert_eq!(rig.count("attempts WHERE state = 'open'"), 2);
}

const TOKENS: [&str; 2] = ["token-a", "token-b"];

/// One record as the A3 Collector stamps it for `tenant`.
fn stamped(tenant: &str, seq: u64) -> Vec<u8> {
    let mut log = record::gen_log(1, tenant, seq, RUN);
    for (key, value) in [
        (record::TRUSTED_TENANT_KEY, tenant.to_string()),
        (record::RECORD_ID_KEY, format!("{tenant}-{seq}")),
    ] {
        log.attributes.push(KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(Value::StringValue(value)),
            }),
            ..Default::default()
        });
    }
    wire::encode_logs_request(vec![log])
}

/// Token and tenant failures must not speak for a running or committed attempt.
/// They do use up an ID nobody has used yet, for good.
#[tokio::test(flavor = "multi_thread")]
async fn a3_identity_failures_never_speak_for_another_attempt() {
    let bearer = |token: &str| format!("Authorization: Bearer {token}\r\n");
    let [a, b] = TOKENS.map(bearer);
    let rig = Rig::start("a3", "hang", Some(LONG), MAX_CONNECTIONS, Some(TOKENS)).await;
    let (open, committed) = (1, 2);
    let _running = rig.send(&(attempt(open) + &a), &stamped("a", 1)).await;
    rig.until_open(1).await;
    rig.ctl("mode ok\n").await;
    let reply = rig.post(&(attempt(committed) + &a), &stamped("a", 2)).await;
    assert_eq!(reply, Some(200));

    let bad = [
        ("missing token", String::new(), "a"),
        ("wrong token", bearer("token-x"), "a"),
        ("bare token", "Authorization: token-a\r\n".to_string(), "a"),
        ("token b, records of a", b.clone(), "a"),
        ("token a, records of b", a.clone(), "b"),
    ];
    for (unknown, (what, auth, tenant)) in (10..).zip(&bad) {
        for (n, expected) in [(open, None), (committed, None), (unknown, Some(403))] {
            let reply = rig.post(&(attempt(n) + auth), &stamped(tenant, 9)).await;
            assert_eq!(reply, expected, "{what}, attempt {n}");
        }
        assert_eq!(rig.state(unknown).await, "refused", "{what}");
        let reply = rig.post(&(attempt(unknown) + &a), &stamped("a", 9)).await;
        assert_eq!(reply, Some(503), "{what}: the ID is used up");
    }
    // A fully valid other tenant learns nothing about the ID either.
    for n in [open, committed] {
        let reply = rig.post(&(attempt(n) + &b), &stamped("b", 9)).await;
        assert_eq!(reply, None, "attempt {n}");
    }
    assert_eq!(rig.state(open).await, "open");
    assert_eq!(rig.state(committed).await, "committed:0");
    assert_eq!(rig.count("deliveries"), 1);

    assert_eq!(
        rig.post(&(attempt(20) + &a), &stamped("a", 3)).await,
        Some(200)
    );
    assert_eq!(
        rig.post(&(attempt(21) + &b), &stamped("b", 3)).await,
        Some(200)
    );
    assert_eq!(rig.count("deliveries WHERE tenant = 'a'"), 2);
    assert_eq!(rig.count("deliveries WHERE tenant = 'b'"), 1);
}
