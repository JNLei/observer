//! In-process tests of the attempt registry's request and control paths.
//! `LONG` attempts never reach their deadline and `SHORT` ones are forced to it.
//! A few tests need an attempt to be seen open within its 1-2 s of work.

use super::*;
use crate::routes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
use opentelemetry_proto::tonic::common::v1::{any_value::Value, AnyValue};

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
        Rig::launch(name, limit, Rig::args(mode, max_handle, tokens)).await
    }

    /// A rig with `--trust-stamps --routes`.
    async fn routed(name: &str, max_handle: Option<Duration>) -> Rig {
        let args = SinkArgs {
            trust_stamps: true,
            routes: true,
            ..Rig::args("ok", max_handle, None)
        };
        Rig::launch(name, MAX_CONNECTIONS, args).await
    }

    fn args(mode: &str, max_handle: Option<Duration>, tokens: Option<[&str; 2]>) -> SinkArgs {
        SinkArgs {
            db: PathBuf::new(),
            listen: String::new(),
            control: String::new(),
            mode: mode.to_string(),
            run: RUN.to_string(),
            tenant_a: tokens.map(|t| t[0].to_string()),
            tenant_b: tokens.map(|t| t[1].to_string()),
            reject_modulus: 2,
            trust_stamps: false,
            attempt_registry: max_handle,
            routes: false,
            arrivals: false,
        }
    }

    async fn launch(name: &str, limit: usize, args: SinkArgs) -> Rig {
        let dir = std::env::temp_dir().join(format!("p1-sink-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let db = dir.join("sink.db");
        let sink = open_sink(SinkArgs { db, ..args }).unwrap();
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

// Routes (R1-R10). `R11`, the CLI check, is in `tests/attempt_registry.rs`.

const SIGNALS: [&str; 2] = ["logs", "traces"];

/// One record of a batch as the intake stamps it: `stamp` is trusted, `claim`
/// is the client's own `bench.tenant`.
struct Stamped {
    stamp: &'static str,
    claim: &'static str,
    batch: u8,
    seq: u64,
}

fn record_id(batch: u8, ordinal: usize) -> String {
    format!("{}-{ordinal}", format!("{batch:02x}").repeat(16))
}

fn string(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.to_string(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(value.to_string())),
        }),
        ..Default::default()
    }
}

/// Encode `records`, after letting `edit` damage each one's attributes.
fn encode(signal: &str, records: &[Stamped], edit: impl Fn(usize, &mut Vec<KeyValue>)) -> Vec<u8> {
    let attributes = |ordinal: usize, r: &Stamped, attrs: &mut Vec<KeyValue>| {
        attrs.push(string(record::TRUSTED_TENANT_KEY, r.stamp));
        attrs.push(string(record::RECORD_ID_KEY, &record_id(r.batch, ordinal)));
        edit(ordinal, attrs);
    };
    let records = records.iter().enumerate();
    if signal == "logs" {
        let logs = records.map(|(i, r)| {
            let mut log = record::gen_log(1, r.claim, r.seq, RUN);
            attributes(i, r, &mut log.attributes);
            log
        });
        wire::encode_logs_request(logs.collect())
    } else {
        let spans = records.map(|(i, r)| {
            let mut span = record::gen_span(1, r.claim, r.seq, RUN);
            attributes(i, r, &mut span.attributes);
            span
        });
        wire::encode_traces_request(spans.collect())
    }
}

fn batch_of_records(tenant: &'static str, batch: u8, seqs: &[u64]) -> Vec<Stamped> {
    seqs.iter()
        .map(|&seq| Stamped {
            stamp: tenant,
            claim: tenant,
            batch,
            seq,
        })
        .collect()
}

fn batch(signal: &str, tenant: &'static str, batch: u8, seqs: &[u64]) -> Vec<u8> {
    encode(signal, &batch_of_records(tenant, batch, seqs), |_, _| {})
}

struct Answer {
    status: u16,
    head: String,
    body: Vec<u8>,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.head
            .lines()
            .find_map(|l| l.strip_prefix(name)?.strip_prefix(": "))
    }

    /// The rejected count of a 200, after checking its partial-success shape.
    fn rejected(&self, signal: &str) -> usize {
        assert_eq!(self.status, 200);
        assert_eq!(self.header("content-type"), Some(PROTO));
        let partial = if signal == "logs" {
            ExportLogsServiceResponse::decode(&self.body[..])
                .unwrap()
                .partial_success
                .map(|p| (p.rejected_log_records, p.error_message))
        } else {
            ExportTraceServiceResponse::decode(&self.body[..])
                .unwrap()
                .partial_success
                .map(|p| (p.rejected_spans, p.error_message))
        };
        partial.map_or(0, |(rejected, message)| {
            assert!(rejected > 0 && !message.is_empty());
            rejected as usize
        })
    }

    /// A routed error: matching encoding, a `Status`, and `Retry-After` only on
    /// the retryable codes.
    fn error(&self) -> u16 {
        assert_eq!(self.header("content-type"), Some(PROTO));
        let status = RpcStatus::decode(&self.body[..]).unwrap();
        let (code, retry_after) = match self.status {
            400 => (3, None),
            429 => (8, Some("1")),
            503 => (14, Some("1")),
            other => panic!("unexpected status {other}"),
        };
        assert_eq!(status.code, code);
        assert!(!status.message.is_empty());
        assert_eq!(self.header("retry-after"), retry_after);
        self.status
    }
}

impl Rig {
    async fn open_request(&self, signal: &str, headers: &str, body: &[u8]) -> TcpStream {
        let head = String::from_utf8(head(headers, body.len())).unwrap();
        let head = head.replace("/v1/logs", &format!("/v1/{signal}"));
        self.raw(head.as_bytes(), body).await
    }

    /// `None` means the connection closed with no bytes.
    async fn exchange(&self, signal: &str, headers: &str, body: &[u8]) -> Option<Answer> {
        use tokio::io::AsyncReadExt;
        let mut s = self.open_request(signal, headers, body).await;
        let mut out = Vec::new();
        let _ = timeout(WAIT, s.read_to_end(&mut out))
            .await
            .expect("bounded reply");
        if out.is_empty() {
            return None;
        }
        let split = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        let head = String::from_utf8(out[..split].to_vec())
            .unwrap()
            .to_ascii_lowercase();
        Some(Answer {
            status: head[9..12].parse().unwrap(),
            body: out[split + 4..].to_vec(),
            head,
        })
    }

    async fn answer(&self, signal: &str, body: &[u8]) -> Answer {
        self.exchange(signal, "", body).await.expect("a reply")
    }

    async fn add(&self, spec: &str) {
        let id = spec.split(' ').next().unwrap();
        assert_eq!(
            self.ctl(&format!("route add {spec}\n")).await,
            format!("route=added {id}\n")
        );
    }

    async fn routes(&self) -> serde_json::Value {
        let reply = self.ctl("routes\n").await;
        serde_json::from_str(&reply).expect(&reply)
    }

    /// `(requests, batches)` of each route, in order.
    async fn hits(&self) -> Vec<(u64, u64)> {
        self.routes().await["routes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| {
                (
                    r["requests"].as_u64().unwrap(),
                    r["batches"].as_u64().unwrap(),
                )
            })
            .collect()
    }

    fn column(&self, sql: &str) -> Vec<String> {
        let db = Connection::open(self.dir.join("sink.db")).unwrap();
        let mut stmt = db.prepare(sql).unwrap();
        let rows = stmt.query_map([], |r| r.get(0)).unwrap();
        rows.collect::<Result<_, _>>().unwrap()
    }

    fn stored(&self) -> Vec<String> {
        self.column(
            "SELECT signal || ' ' || tenant || ' ' || seq || ' ' || record_id
             FROM deliveries ORDER BY id",
        )
    }

    fn rejections(&self) -> Vec<String> {
        self.column("SELECT signal || ' ' || tenant || ' ' || seq FROM rejections ORDER BY rowid")
    }
}

fn row(signal: &str, tenant: &str, seq: u64, batch: u8, ordinal: usize) -> String {
    format!("{signal} {tenant} {seq} {}", record_id(batch, ordinal))
}

#[tokio::test(flavor = "multi_thread")]
async fn r01_flag_off_has_no_route_verbs() {
    for (name, max_handle) in [("r01", None), ("r01-registry", Some(LONG))] {
        let rig = Rig::new(name, "ok", max_handle).await;
        assert_eq!(
            rig.ctl("route add x * * * always 503\nroutes\nroute clear\n")
                .await,
            "error=unknown command route\nerror=unknown command routes\n\
             error=unknown command route\n"
        );
        assert_eq!(
            rig.ctl("mode 429\nmode partial:1\nmode delay:5\nmode\n")
                .await,
            "error=unknown mode 429\nerror=unknown mode partial:1\n\
             error=unknown mode delay:5\nmode=ok\n"
        );
        assert_eq!(rig.post("", &batch("logs", "a", 1, &[1])).await, Some(200));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn r02_a_route_faults_only_its_tenant() {
    for (name, max_handle) in [("r02", None), ("r02-registry", Some(LONG))] {
        let rig = Rig::routed(name, max_handle).await;
        rig.add("down a * * always 503").await;
        for signal in SIGNALS {
            let refused = rig.answer(signal, &batch(signal, "a", 1, &[1])).await;
            assert_eq!(refused.error(), 503);
            let served = rig.answer(signal, &batch(signal, "b", 2, &[1])).await;
            assert_eq!(served.rejected(signal), 0);
        }
        assert_eq!(
            rig.stored(),
            [row("logs", "b", 1, 2, 0), row("traces", "b", 1, 2, 0)]
        );
        assert_eq!(rig.hits().await, [(2, 2)]);
        assert_eq!(rig.routes().await["unrouted"], 2);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn r03_signal_and_sequence_bounds_are_inclusive() {
    let rig = Rig::routed("r03", None).await;
    rig.add("logs a logs 5-7 always 503").await;
    rig.add("spans a traces 10-12 always 400").await;
    let mut expected = Vec::new();
    for (n, (signal, seqs, status)) in (1u8..).zip([
        ("logs", &[4u64, 5][..], 200),
        ("logs", &[5], 503),
        ("logs", &[7, 8], 503),
        ("logs", &[8], 200),
        ("logs", &[10], 200),
        ("traces", &[5], 200),
        ("traces", &[9, 10], 200),
        ("traces", &[10], 400),
        ("traces", &[12, 13], 400),
        ("traces", &[13], 200),
    ]) {
        let reply = rig.answer(signal, &batch(signal, "a", n, seqs)).await;
        if status == 200 {
            assert_eq!(reply.rejected(signal), 0, "{signal} {seqs:?}");
            let rows = seqs.iter().enumerate();
            expected.extend(rows.map(|(i, &seq)| row(signal, "a", seq, n, i)));
        } else {
            assert_eq!(reply.error(), status, "{signal} {seqs:?}");
        }
    }
    assert_eq!(rig.stored(), expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn r04_first_counts_the_retry_of_one_batch() {
    let rig = Rig::routed("r04", Some(LONG)).await;
    rig.add("lost a * * first:1 commit_then_drop_reply").await;
    let mut expected = Vec::new();
    for (signal, first) in [("logs", 1u8), ("traces", 3)] {
        for (n, seqs) in [(first, &[1u64, 2][..]), (first + 1, &[3])] {
            let body = batch(signal, "a", n, seqs);
            let attempts = u64::from(n) * 2;
            let lost = rig.exchange(signal, &attempt(attempts), &body).await;
            assert!(lost.is_none());
            assert_eq!(rig.state(attempts).await, "committed:0");
            let retry = rig.exchange(signal, &attempt(attempts + 1), &body).await;
            assert_eq!(retry.unwrap().rejected(signal), 0);
            let rows: Vec<String> = seqs
                .iter()
                .enumerate()
                .map(|(i, &seq)| row(signal, "a", seq, n, i))
                .collect();
            expected.extend(rows.clone());
            expected.extend(rows);
        }
    }
    assert_eq!(rig.stored(), expected);
    assert_eq!(rig.hits().await, [(4, 4)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn r05_same_sequences_in_another_batch_count_separately() {
    let rig = Rig::routed("r05", None).await;
    rig.add("once a * * first:1 503").await;
    for signal in SIGNALS {
        let bodies = [1, 2].map(|n| batch(signal, "a", n, &[1, 2]));
        for body in &bodies {
            assert_eq!(rig.answer(signal, body).await.error(), 503);
        }
        for body in &bodies {
            assert_eq!(rig.answer(signal, body).await.rejected(signal), 0);
        }
    }
    assert_eq!(rig.count("deliveries"), 8);
    assert_eq!(rig.hits().await, [(4, 4)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn r06_partial_rejects_the_first_k_records() {
    let rig = Rig::routed("r06", Some(LONG)).await;
    rig.add("some a * 1-99 always partial:3").await;
    rig.add("all a * 100-199 always partial:9").await;
    rig.add("exact a * 200-299 always partial:5").await;
    let (mut stored, mut rejected) = (Vec::new(), Vec::new());
    let mut n = 0u8;
    for signal in SIGNALS {
        // Sequences descend: rejection goes by position, not by value.
        for (top, k) in [(5u64, 3usize), (105, 5), (205, 5)] {
            n += 1;
            let seqs: Vec<u64> = (0..5).map(|i| top - i).collect();
            let body = batch(signal, "a", n, &seqs);
            let reply = rig.exchange(signal, &attempt(n.into()), &body).await;
            assert_eq!(reply.unwrap().rejected(signal), k);
            assert_eq!(rig.state(n.into()).await, format!("committed:{k}"));
            for (i, &seq) in seqs.iter().enumerate() {
                if i < k {
                    rejected.push(format!("{signal} a {seq}"));
                } else {
                    stored.push(row(signal, "a", seq, n, i));
                }
            }
        }
    }
    assert_eq!(rig.stored(), stored);
    assert_eq!(rig.rejections(), rejected);
}

#[tokio::test(flavor = "multi_thread")]
async fn r07_429_is_retryable_and_recorded_as_refused() {
    for (name, max_handle) in [("r07", None), ("r07-registry", Some(LONG))] {
        let rig = Rig::routed(name, max_handle).await;
        rig.add("busy a * * first:1 429").await;
        let mut expected = Vec::new();
        for (n, signal) in [(1u8, "logs"), (2, "traces")] {
            let body = batch(signal, "a", n, &[1]);
            let id = u64::from(n) * 2;
            let refused = rig.exchange(signal, &attempt(id), &body).await.unwrap();
            assert_eq!(refused.error(), 429);
            assert_eq!(rig.stored(), expected);
            if max_handle.is_some() {
                assert_eq!(rig.state(id).await, "refused");
                let ended = format!(
                    "attempts WHERE id = '{}' AND http_status = 429",
                    self::id(id)
                );
                assert_eq!(rig.count(&ended), 1);
            }
            let retry = rig.exchange(signal, &attempt(id + 1), &body).await;
            assert_eq!(retry.unwrap().rejected(signal), 0);
            expected.push(row(signal, "a", 1, n, 0));
            assert_eq!(rig.stored(), expected);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn r08_delayed_work_commits_after_disconnect() {
    let rig = Rig::routed("r08", Some(LONG)).await;
    rig.add("slow a * * always delay:1000").await;
    let mut expected = Vec::new();
    for (n, signal) in [(1u8, "logs"), (2, "traces")] {
        let body = batch(signal, "a", n, &[1]);
        let stream = rig.open_request(signal, &attempt(n.into()), &body).await;
        rig.until_open(1).await;
        drop(stream);
        assert_eq!(rig.state(n.into()).await, "open");
        assert_eq!(rig.stored(), expected);
        rig.until(n.into(), "committed:0").await;
        expected.push(row(signal, "a", 1, n, 0));
        assert_eq!(rig.stored(), expected);
    }
    assert_eq!(rig.hits().await, [(2, 2)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn r09_only_the_trusted_stamp_selects_a_route() {
    let rig = Rig::routed("r09", None).await;
    rig.add("down a * * always 503").await;
    let claimed = |stamp, claim, batch| {
        [Stamped {
            stamp,
            claim,
            batch,
            seq: 1,
        }]
    };
    let mut expected = Vec::new();
    let mut unrouted = 0;
    for (n, signal) in [(1u8, "logs"), (2, "traces")] {
        let routed = encode(signal, &claimed("a", "b", n), |_, _| {});
        assert_eq!(rig.answer(signal, &routed).await.error(), 503);
        let other = encode(signal, &claimed("b", "a", n + 10), |_, _| {});
        assert_eq!(rig.answer(signal, &other).await.rejected(signal), 0);
        expected.push(row(signal, "b", 1, n + 10, 0));

        let mut mixed = batch_of_records("a", n + 20, &[1]);
        mixed.extend(batch_of_records("b", n + 20, &[2]));
        let mixed = encode(signal, &mixed, |_, _| {});
        assert_eq!(rig.answer(signal, &mixed).await.rejected(signal), 0);
        expected.push(row(signal, "a", 1, n + 20, 0));
        expected.push(row(signal, "b", 2, n + 20, 1));
        unrouted += 2;
    }
    assert_eq!(rig.stored(), expected);
    assert_eq!(rig.hits().await, [(2, 2)]);
    assert_eq!(rig.routes().await["unrouted"], unrouted);

    // A stamp that disagrees with the bearer token takes no route either.
    let args = SinkArgs {
        trust_stamps: true,
        routes: true,
        ..Rig::args("ok", None, Some(TOKENS))
    };
    let rig = Rig::launch("r09-token", MAX_CONNECTIONS, args).await;
    rig.add("down * * * always 503").await;
    let auth = format!("Authorization: Bearer {}\r\n", TOKENS[0]);
    let forged = batch("logs", "b", 1, &[1]);
    assert_eq!(rig.post(&auth, &forged).await, Some(403));
    assert_eq!(rig.hits().await, [(0, 0)]);
    assert_eq!(
        rig.post(&auth, &batch("logs", "a", 2, &[1])).await,
        Some(503)
    );
    assert_eq!(rig.hits().await, [(1, 1)]);
}

/// Requests without a whole, unambiguous identity keep the global mode, so they
/// cannot use up another request's hit.
#[tokio::test(flavor = "multi_thread")]
async fn r10_unidentified_requests_take_no_hit() {
    let rig = Rig::routed("r10-identity", None).await;
    rig.add("once * * * first:1 429").await;
    let without =
        |key: &'static str| move |_: usize, a: &mut Vec<KeyValue>| a.retain(|kv| kv.key != key);
    let second = |key: &'static str, value: String| {
        move |i: usize, a: &mut Vec<KeyValue>| {
            if i == 1 {
                a.retain(|kv| kv.key != key);
                a.push(string(key, &value));
            }
        }
    };
    let records = batch_of_records("a", 1, &[1, 2]);
    let other_run = string(record::RUN_KEY, "other");
    for signal in SIGNALS {
        let bodies = [
            (
                403,
                encode(signal, &records, without(record::TRUSTED_TENANT_KEY)),
            ),
            (
                403,
                encode(signal, &records, without(record::RECORD_ID_KEY)),
            ),
            (
                403,
                encode(
                    signal,
                    &records,
                    second(record::TRUSTED_TENANT_KEY, String::new()),
                ),
            ),
            (
                403,
                encode(signal, &records, |_, a| a.push(other_run.clone())),
            ),
            (400, encode(signal, &records, without(record::SEQ_KEY))),
            (
                200,
                encode(
                    signal,
                    &records,
                    second(record::RECORD_ID_KEY, record_id(2, 1)),
                ),
            ),
            (
                200,
                encode(
                    signal,
                    &records,
                    second(record::RECORD_ID_KEY, "a-1".to_string()),
                ),
            ),
            (
                200,
                encode(signal, &records, |_, a| {
                    a.push(string(record::TRUSTED_TENANT_KEY, "a"))
                }),
            ),
            (
                200,
                encode(signal, &records, |_, a| {
                    a.push(string(record::RECORD_ID_KEY, &record_id(1, 0)))
                }),
            ),
        ];
        for (i, (status, body)) in bodies.iter().enumerate() {
            assert_eq!(
                rig.answer(signal, body).await.status,
                *status,
                "{signal} {i}"
            );
        }
    }
    assert_eq!(rig.answer("logs", b"\xff").await.status, 400);
    assert_eq!(rig.hits().await, [(0, 0)]);
    assert_eq!(rig.routes().await["unrouted"], 19);
    let valid = batch("logs", "a", 1, &[1, 2]);
    assert_eq!(rig.answer("logs", &valid).await.error(), 429);
    assert_eq!(rig.hits().await, [(1, 1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn r10_bad_route_commands_change_nothing() {
    let rig = Rig::routed("r10-grammar", None).await;
    let empty = serde_json::json!({"routes": [], "unrouted": 0, "overflow": 0});
    let long = "x".repeat(routes::MAX_NAME + 1);
    let mut bad: Vec<String> = [
        "route",
        "route add",
        "route drop x",
        "route del x",
        "route clear now",
        "routes now",
        "route add x a logs 1-2 always",
        "route add x a logs 1-2 always 503 extra",
        "route add x a metrics * always 503",
        "route add x a logs 2-1 always 503",
        "route add x a logs 0-1 always 503",
        "route add x a logs 1- always 503",
        "route add x a logs +1-2 always 503",
        "route add x a logs 1 always 503",
        "route add x a logs * first 503",
        "route add x a logs * first:0 503",
        "route add x a logs * first:1000001 503",
        "route add x a logs * sometimes 503",
        "route add x a logs * always 500",
        "route add x a logs * always hang",
        "route add x a logs * always delay",
        "route add x a logs * always delay:0",
        "route add x a logs * always delay:3600001",
        "route add x a logs * always partial",
        "route add x a logs * always partial:0",
        "route add x a logs * always partial:-1",
    ]
    .map(String::from)
    .to_vec();
    bad.push(format!("route add {long} a logs * always 503"));
    bad.push(format!("route add x {long} logs * always 503"));
    for line in &bad {
        let reply = rig.ctl(&format!("{line}\n")).await;
        assert!(reply.starts_with("error="), "{line}: {reply}");
        assert_eq!(reply.matches('\n').count(), 1, "{line}");
        assert_eq!(rig.routes().await, empty, "{line}");
    }
    assert_eq!(rig.ctl("mode 429\n").await, "error=unknown mode 429\n");

    rig.add("x a logs 3-4 first:2 partial:1").await;
    let reply = rig.ctl("route add x b * * always ok\n").await;
    assert_eq!(reply, "error=route x exists\n");
    assert_eq!(
        rig.routes().await["routes"],
        serde_json::json!([
            {"id": "x", "spec": "a logs 3-4 first:2 partial:1", "requests": 0, "batches": 0}
        ])
    );
    let registry = Rig::routed("r10-hang", Some(LONG)).await;
    registry.add("h a * * always hang").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn r10_first_match_wins_and_counts_survive_removal() {
    let rig = Rig::routed("r10-order", None).await;
    rig.add("one a * * first:1 400").await;
    rig.add("two a * * first:2 429").await;
    let body = batch("logs", "a", 1, &[1]);
    for status in [400, 429, 429] {
        assert_eq!(rig.answer("logs", &body).await.error(), status);
    }
    assert_eq!(rig.answer("logs", &body).await.rejected("logs"), 0);
    assert_eq!(rig.hits().await, [(1, 1), (2, 1)]);
    assert_eq!(rig.routes().await["unrouted"], 1);

    let removed: serde_json::Value =
        serde_json::from_str(&rig.ctl("route del one\n").await).unwrap();
    assert_eq!(
        (&removed["id"], &removed["requests"]),
        (&"one".into(), &1.into())
    );
    let last: serde_json::Value = serde_json::from_str(&rig.ctl("route clear\n").await).unwrap();
    assert_eq!(last["routes"][0]["requests"], 2);
    assert_eq!(
        rig.routes().await,
        serde_json::json!({"routes": [], "unrouted": 1, "overflow": 0})
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn r10_fenced_and_duplicate_requests_take_no_hit() {
    let rig = Rig::routed("r10-fenced", Some(LONG)).await;
    rig.add("slow a * 100-100 always delay:1000").await;
    rig.add("once a * * first:1 503").await;
    let body = batch("logs", "a", 1, &[1]);
    assert_eq!(rig.state(1).await, "refused");
    assert_eq!(rig.post(&attempt(1), &body).await, Some(503));

    let slow = batch("logs", "a", 2, &[100]);
    let mut original = rig.send(&attempt(2), &slow).await;
    rig.until_open(1).await;
    assert_eq!(rig.post(&attempt(2), &slow).await, None);
    assert_eq!(status(&mut original).await, Some(200));
    assert_eq!(rig.post(&attempt(2), &slow).await, None);

    assert_eq!(rig.ctl("resolve legacy\n").await, "{\"open\":0}\n");
    assert_eq!(rig.post("", &body).await, Some(503));
    assert_eq!(rig.hits().await, [(1, 1), (0, 0)]);
    assert_eq!(rig.routes().await["unrouted"], 0);

    let first = rig.exchange("logs", &attempt(3), &body).await.unwrap();
    assert_eq!(first.error(), 503);
    assert_eq!(rig.hits().await, [(1, 1), (1, 1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn r10_bounds_set_overflow() {
    let rig = Rig::routed("r10-bounds", None).await;
    rig.add("once a logs * first:1 503").await;
    rig.add("rest a traces * always 429").await;
    for n in 2..routes::MAX_ROUTES {
        rig.add(&format!("r{n} b * * always ok")).await;
    }
    let reply = rig.ctl("route add over a * * always ok\n").await;
    assert_eq!(reply, "error=route table full\n");
    assert_eq!(rig.routes().await["overflow"], 1);

    let identity = |n: usize| Identity {
        tenant: "a".into(),
        signal: "logs",
        first_seq: n as u64,
        batch: n.to_string(),
    };
    {
        let mut routes = rig.sink.routes.as_ref().unwrap().lock().unwrap();
        for n in 0..routes::MAX_BATCHES {
            assert_eq!(routes.choose(Some(&identity(n))), Some(Mode::Serve503));
        }
    }
    assert_eq!(rig.routes().await["overflow"], 1);
    // An untracked `first:N` keeps the global mode; `always` still applies.
    // These sequences are above every synthetic one.
    let logs = batch("logs", "a", 1, &[20_000]);
    assert_eq!(rig.answer("logs", &logs).await.rejected("logs"), 0);
    let traces = batch("traces", "a", 2, &[20_001]);
    assert_eq!(rig.answer("traces", &traces).await.error(), 429);
    let routes = rig.routes().await;
    assert_eq!(routes["overflow"], 3);
    assert_eq!(routes["routes"][1]["requests"], 1);
    assert_eq!(routes["routes"][1]["batches"], 0);
    rig.ctl("route clear\n").await;
    assert_eq!(rig.routes().await["overflow"], 3);
}

// Arrivals (S7b). `A8`, the CLI check, is in `tests/attempt_registry.rs`.

/// `(attempt, tenant, signal, batch, first, last, records, route, mode)`.
type Arrival = (
    Option<String>,
    String,
    String,
    String,
    i64,
    i64,
    i64,
    Option<String>,
    String,
);

impl Rig {
    /// A rig with `--trust-stamps --routes --arrivals`.
    async fn recording(name: &str, max_handle: Option<Duration>) -> Rig {
        let args = SinkArgs {
            trust_stamps: true,
            routes: true,
            arrivals: true,
            ..Rig::args("ok", max_handle, None)
        };
        Rig::launch(name, MAX_CONNECTIONS, args).await
    }

    fn arrivals(&self) -> Vec<Arrival> {
        let db = Connection::open(self.dir.join("sink.db")).unwrap();
        let mut rows = db
            .prepare(
                "SELECT attempt, tenant, signal, batch, first_seq, last_seq, records, route, mode
                 FROM arrivals ORDER BY id",
            )
            .unwrap();
        rows.query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
    }

    async fn arrival_status(&self) -> (i64, i64) {
        let reply = self.ctl("arrivals\n").await;
        let json: serde_json::Value = serde_json::from_str(&reply).expect(&reply);
        (
            json["rows"].as_i64().unwrap(),
            json["failed"].as_i64().unwrap(),
        )
    }
}

fn batch_hex(batch: u8) -> String {
    format!("{batch:02x}").repeat(16)
}

/// `route` is `(route id, mode)`.
fn arrival(
    attempt_id: Option<u64>,
    signal: &str,
    batch: u8,
    seqs: (i64, i64),
    route: (Option<&str>, &str),
) -> Arrival {
    (
        attempt_id.map(id),
        "a".to_string(),
        signal.to_string(),
        batch_hex(batch),
        seqs.0,
        seqs.1,
        seqs.1 - seqs.0 + 1,
        route.0.map(String::from),
        route.1.to_string(),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a1_flag_off_records_nothing() {
    for rig in [
        Rig::new("arr1", "ok", None).await,
        Rig::routed("arr1-routes", Some(LONG)).await,
    ] {
        assert_eq!(
            rig.ctl("arrivals\n").await,
            "error=unknown command arrivals\n"
        );
        assert_eq!(rig.count("sqlite_master WHERE name = 'arrivals'"), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a2_each_registered_attempt_has_one_row_with_its_route() {
    let rig = Rig::recording("arr2", Some(LONG)).await;
    rig.add("busy a logs 20-20 first:1 429").await;
    rig.add("some a * 30-30 always partial:1").await;
    for (n, signal) in [(1, "logs"), (2, "traces")] {
        let body = batch(signal, "a", n as u8, &[n, n + 1]);
        let reply = rig.exchange(signal, &attempt(n), &body).await.unwrap();
        assert_eq!(reply.status, 200);
    }
    // A routed refusal is recorded, then its batch again as it is replayed.
    let refused = batch("logs", "a", 3, &[20]);
    let reply = rig.exchange("logs", &attempt(3), &refused).await.unwrap();
    assert_eq!(reply.error(), 429);
    assert_eq!(rig.post(&attempt(4), &refused).await, Some(200));
    let partial = batch("logs", "a", 4, &[30, 31]);
    assert_eq!(rig.post(&attempt(5), &partial).await, Some(200));
    // Header-less work has the sink's own key.
    assert_eq!(rig.post("", &batch("logs", "a", 5, &[40])).await, Some(200));
    // None of these is registered: a used ID, a fenced ID, a fenced sender.
    assert_eq!(rig.post(&attempt(1), &refused).await, None);
    assert_eq!(rig.state(9).await, "refused");
    assert_eq!(rig.post(&attempt(9), &refused).await, Some(503));
    assert_eq!(rig.ctl("resolve legacy\n").await, "{\"open\":0}\n");
    assert_eq!(rig.post("", &refused).await, Some(503));

    let mut rows = rig.arrivals();
    let legacy = rows.pop().unwrap();
    assert!(legacy.0.unwrap().starts_with("legacy:"));
    assert_eq!((legacy.3, legacy.4), (batch_hex(5), 40));
    assert_eq!(
        rows,
        [
            arrival(Some(1), "logs", 1, (1, 2), (None, "ok")),
            arrival(Some(2), "traces", 2, (2, 3), (None, "ok")),
            arrival(Some(3), "logs", 3, (20, 20), (Some("busy"), "429")),
            arrival(Some(4), "logs", 3, (20, 20), (None, "ok")),
            arrival(Some(5), "logs", 4, (30, 31), (Some("some"), "partial:1")),
        ]
    );
    assert_eq!(rig.arrival_status().await, (6, 0));
    assert_eq!(rig.hits().await, [(1, 1), (1, 1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a3_the_row_is_durable_before_the_work() {
    let rig = Rig::recording("arr3", Some(LONG)).await;
    rig.add("held a * * always hang").await;
    let _held = rig.send(&attempt(1), &batch("logs", "a", 1, &[1])).await;
    rig.until_open(1).await;
    let deadline = Instant::now() + WAIT;
    while rig.count("arrivals") != 1 {
        assert!(Instant::now() < deadline, "no row while open");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.count("deliveries"), 0);

    // Without the registry there is no attempt, only the row.
    let rig = Rig::recording("arr3-bare", None).await;
    rig.add("slow a * * always delay:1000").await;
    let body = batch("logs", "a", 1, &[1]);
    let mut slow = rig.send(&attempt(1), &body).await;
    let deadline = Instant::now() + WAIT;
    while rig.count("arrivals") != 1 {
        assert!(Instant::now() < deadline, "no row during the delay");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(rig.count("deliveries"), 0);
    assert_eq!(status(&mut slow).await, Some(200));
    let row = arrival(None, "logs", 1, (1, 1), (Some("slow"), "delay:1000"));
    assert_eq!(rig.arrivals(), [row]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a4_identical_copies_and_a_replay_differ_by_batch() {
    let rig = Rig::recording("arr4", None).await;
    for n in [1, 2, 2] {
        let reply = rig.answer("logs", &batch("logs", "a", n, &[7])).await;
        assert_eq!(reply.status, 200);
    }
    let batches: Vec<String> = rig.arrivals().into_iter().map(|a| a.3).collect();
    assert_eq!(batches, [batch_hex(1), batch_hex(2), batch_hex(2)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a5_a_request_without_one_identity_is_left_unattributed() {
    let rig = Rig::recording("arr5", None).await;
    let records = batch_of_records("a", 1, &[1, 2]);
    let mixed_batch = encode("logs", &records, |i, a| {
        if i == 1 {
            a.retain(|kv| kv.key != record::RECORD_ID_KEY);
            a.push(string(record::RECORD_ID_KEY, &record_id(2, 1)));
        }
    });
    let bodies = [
        (200, mixed_batch),
        (200, batch("logs", "a", 1, &[1, 3])),
        (200, batch("logs", "a", 1, &[2, 1])),
        (400, b"\xff".to_vec()),
    ];
    for (status, body) in &bodies {
        assert_eq!(rig.answer("logs", body).await.status, *status);
    }
    let rows: Vec<_> = rig
        .arrivals()
        .into_iter()
        .map(|a| (a.1, a.3, a.4, a.5, a.6))
        .collect();
    let unattributed = |records| (String::new(), String::new(), 0, 0, records);
    assert_eq!(
        rows,
        [
            unattributed(2),
            unattributed(2),
            unattributed(2),
            unattributed(0)
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a6_a_failed_row_stops_the_work_and_stays_reported() {
    let fault = "CREATE TRIGGER fault BEFORE INSERT ON arrivals
                 BEGIN SELECT RAISE(ABORT, 'injected'); END";
    for (name, max_handle) in [("arr6", Some(LONG)), ("arr6-bare", None)] {
        let rig = Rig::recording(name, max_handle).await;
        // Even a routed refusal is not labelled as the planned fault.
        rig.add("busy a * 1-1 always 429").await;
        rig.sql(fault);
        let body = batch("logs", "a", 1, &[1]);
        let reply = rig.exchange("logs", &attempt(1), &body).await.unwrap();
        assert_eq!((reply.status, reply.body.len()), (503, 0), "{name}");
        assert_eq!(rig.arrival_status().await, (0, 1), "{name}");
        // The fault is gone, yet the evidence has a hole: nothing more runs.
        rig.sql("DROP TRIGGER fault");
        let later = batch("logs", "a", 2, &[2]);
        let reply = rig.exchange("logs", &attempt(2), &later).await.unwrap();
        assert_eq!((reply.status, reply.body.len()), (503, 0), "{name}");
        assert_eq!(rig.arrival_status().await, (0, 2), "{name}");
        assert_eq!(rig.count("deliveries"), 0, "{name}");
        assert_eq!(rig.count("rejections"), 0, "{name}");
        if max_handle.is_some() {
            // Registered attempts with no row: visible after a restart too.
            let refused = "attempts WHERE state = 'refused' AND http_status = 503";
            assert_eq!(rig.count(refused), 2);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a7_a_commit_failure_on_a_routed_request_is_not_synthetic() {
    for (name, max_handle) in [("arr7", Some(LONG)), ("arr7-bare", None)] {
        let rig = Rig::recording(name, max_handle).await;
        rig.add("fine a * * always ok").await;
        rig.sql(
            "CREATE TRIGGER fault BEFORE INSERT ON deliveries
             BEGIN SELECT RAISE(ABORT, 'injected'); END",
        );
        let body = batch("logs", "a", 1, &[1]);
        let reply = rig.exchange("logs", &attempt(1), &body).await.unwrap();
        assert_eq!((reply.status, reply.body.len()), (503, 0), "{name}");
        let row = arrival(
            max_handle.map(|_| 1),
            "logs",
            1,
            (1, 1),
            (Some("fine"), "ok"),
        );
        assert_eq!(rig.arrivals(), [row], "{name}");
        assert_eq!(rig.arrival_status().await, (1, 0), "{name}");
    }
}

/// One request's finalize is one transaction: a failure on its second row
/// leaves the first unmarked, which a transaction per row would not.
#[tokio::test(flavor = "multi_thread")]
async fn finalize_marks_a_request_in_one_transaction() {
    let rig = Rig::new("finalize", "ok", None).await;
    let rows = [delivery(1), delivery(2)].map(|[d]| d);
    let (at, ids) = commit(&rows, &[], 1, &rig.sink, None).unwrap();
    rig.sql(&format!(
        "CREATE TRIGGER fault BEFORE UPDATE ON deliveries WHEN NEW.id = {}
         BEGIN SELECT RAISE(ABORT, 'injected'); END",
        ids[1]
    ));
    assert!(finalize(&ids, at, &rig.sink, true).is_err());
    assert_eq!(rig.count("deliveries WHERE committed_ns != 0"), 0);
    rig.sql("DROP TRIGGER fault");
    finalize(&ids, at, &rig.sink, true).unwrap();
    assert_eq!(
        rig.count("deliveries WHERE committed_ns != 0 AND replied_ns IS NOT NULL"),
        2
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn progress_reports_the_peak_of_concurrent_requests() {
    let rig = Rig::new("peak", "delay", None).await;
    let body = logs(RUN, &[1]);
    let mut first = rig.send("", &body).await;
    let mut second = rig.send("", &body).await;
    assert_eq!(status(&mut first).await, Some(200));
    assert_eq!(status(&mut second).await, Some(200));
    let progress: serde_json::Value = serde_json::from_str(&rig.ctl("progress\n").await).unwrap();
    assert_eq!(progress["peak_in_flight"], 2);
    assert_eq!(progress["committed"], 2);
}
