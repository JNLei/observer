//! The driver as a process: refusals, lifecycle and evidence. Loopback and
//! synthetic data only; the sink here is a stub that answers 200.

use observer_observe::authority::{
    Action, Authority, Capture, CredentialConfig, Key, TenantConfig,
};
use serde_json::Value;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    sync::atomic::{AtomicU32, Ordering},
    sync::mpsc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const DRIVER: &str = env!("CARGO_BIN_EXE_p1-observe");

struct Temp(PathBuf);

impl Temp {
    fn new() -> Temp {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!("p1-observe-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Temp(path)
    }

    fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, text).unwrap();
        path
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A provisioned state directory and an ingest token for tenant `a`.
fn provision(root: &Path) -> (PathBuf, String) {
    let dir = root.join("state");
    let authority = Authority::open(&dir, true).unwrap();
    authority.provision(&dir, false).unwrap();
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token")).unwrap();
    let owner = authority
        .bootstrap(&Key::from_token(ticket.trim()).unwrap())
        .unwrap();
    let owner = Key::from_token(&owner.token).unwrap();
    authority
        .create_tenant(
            &owner,
            TenantConfig {
                tenant: "a".into(),
                capture: Capture::Full,
            },
        )
        .unwrap();
    let credential = authority
        .issue(
            &owner,
            "a",
            CredentialConfig {
                service: "svc".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    (dir, credential.token)
}

fn serve_args(dir: &Path, listen: &str, config: &Path, events: &Path) -> Vec<String> {
    [
        "serve",
        "--dir",
        dir.to_str().unwrap(),
        "--listen",
        listen,
        "--config",
        config.to_str().unwrap(),
        "--events",
        events.to_str().unwrap(),
    ]
    .map(String::from)
    .to_vec()
}

/// Run to completion, which every refused start must reach on its own.
fn run(args: &[String]) -> (Option<i32>, String) {
    let mut child = Command::new(DRIVER)
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let status = wait(&mut child, Duration::from_secs(10));
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    (status.code(), stderr)
}

fn wait(child: &mut Child, limit: Duration) -> ExitStatus {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!("driver did not exit within {limit:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

struct Driver {
    child: Child,
    port: u16,
}

impl Driver {
    fn start(dir: &Path, config: &Path, events: &Path) -> Driver {
        let mut child = Command::new(DRIVER)
            .args(serve_args(dir, "127.0.0.1:0", config, events))
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let _ = BufReader::new(stdout).read_line(&mut line);
            let _ = tx.send(line);
        });
        let line = rx.recv_timeout(Duration::from_secs(10));
        let port = line
            .ok()
            .and_then(|l| l.trim().strip_prefix("LISTENING 127.0.0.1:")?.parse().ok());
        let Some(port) = port else {
            let _ = child.kill();
            panic!("driver did not report LISTENING");
        };
        Driver { child, port }
    }

    fn terminate(&mut self) {
        let sent = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
    }

    fn stop(mut self) -> Option<i32> {
        self.terminate();
        wait(&mut self.child, Duration::from_secs(15)).code()
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Answer every request with an empty 200 and report each path.
fn stub_sink() -> (u16, mpsc::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.unwrap());
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.trim().is_empty() {
                    break;
                }
                if let Some((name, value)) = line.split_once(':') {
                    if name.eq_ignore_ascii_case("content-length") {
                        length = value.trim().parse().unwrap();
                    }
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            reader
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .unwrap();
            let _ = tx.send(request.split(' ').nth(1).unwrap().to_string());
        }
    });
    (port, rx)
}

const BODY_MARKER: &str = "synthetic-body-marker";

fn send_log(port: u16, token: &str) -> TcpStream {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let body = format!(
        r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{{"timeUnixNano":"{now}","body":{{"stringValue":"{BODY_MARKER}"}}}}]}}]}}]}}"#
    );
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    write!(
        stream,
        "POST /v1/logs HTTP/1.1\r\nhost: localhost\r\nauthorization: Bearer {token}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
    stream
}

fn status_of(mut stream: TcpStream) -> u16 {
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    reply.split(' ').nth(1).unwrap().parse().unwrap()
}

fn wait_for_indexed(port: u16, token: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        write!(
            stream,
            "GET /v1/status HTTP/1.1\r\nhost: localhost\r\nauthorization: Bearer {token}\r\n\r\n"
        )
        .unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut reply = String::new();
        stream.read_to_string(&mut reply).unwrap();
        let body = reply.split_once("\r\n\r\n").unwrap().1;
        let status: Value = serde_json::from_str(body).unwrap();
        if status["signals"]["logs"]["indexed"] == 1 {
            return;
        }
        assert!(Instant::now() < deadline, "not indexed: {body}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn events(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn of<'a>(events: &'a [Value], kind: &str) -> Vec<&'a Value> {
    events.iter().filter(|e| e["event"] == kind).collect()
}

#[cfg(feature = "failpoints")]
fn wait_for_event(path: &Path, kind: &str) -> Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let text = std::fs::read_to_string(path).unwrap_or_default();
        // Only whole lines: the writer may be mid-append.
        let found = text
            .split_inclusive('\n')
            .filter(|l| l.ends_with('\n'))
            .map(|l| serde_json::from_str::<Value>(l).unwrap())
            .find(|e| e["event"] == kind);
        if let Some(event) = found {
            return event;
        }
        assert!(Instant::now() < deadline, "no {kind} event");
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn bad_arguments_and_addresses_are_refused_before_any_io() {
    let temp = Temp::new();
    let dir = temp.0.join("absent");
    let config = temp.0.join("absent.json");
    let out = temp.0.join("e.jsonl");

    for listen in ["0.0.0.0:0", "[::1]:0", "localhost:0", "10.0.0.1:80"] {
        let (code, stderr) = run(&serve_args(&dir, listen, &config, &out));
        // The config does not exist, so this error shows the address came first.
        assert_eq!(code, Some(1), "{listen}");
        assert!(stderr.contains("--listen"), "{listen}: {stderr}");
    }
    let good = serve_args(&dir, "127.0.0.1:0", &config, &out);
    let mut extra = good.clone();
    extra.extend(["--sink".to_string(), "x".to_string()]);
    let mut twice = good.clone();
    twice.extend(["--listen".to_string(), "127.0.0.1:0".to_string()]);
    let mut short = good.clone();
    short.truncate(good.len() - 2);
    let mut wrong = good.clone();
    wrong[0] = "init".into();
    for args in [extra, twice, short, wrong, Vec::new()] {
        let (code, stderr) = run(&args);
        assert_eq!(code, Some(1), "{args:?}");
        assert!(stderr.contains("usage:"), "{args:?}: {stderr}");
    }
    assert!(!out.exists() && !dir.exists());
}

#[test]
fn a_bad_config_is_refused_before_the_state_is_touched() {
    let temp = Temp::new();
    let (dir, _) = provision(&temp.0);
    let out = temp.0.join("e.jsonl");
    for (text, expect) in [
        (r#"{"intak":{}}"#, "invalid config"),
        (
            r#"{"consumers":{"logs":{"url":"http://example.com:80/v1/logs"}}}"#,
            "consumers.logs.url",
        ),
        (
            r#"{"consumers":{"logs":{"url":"http://127.0.0.1:1/v1/logs","probe":"10.0.0.1:9"}}}"#,
            "consumers.logs.probe",
        ),
    ] {
        let config = temp.file("c.json", text);
        let (code, stderr) = run(&serve_args(&dir, "127.0.0.1:0", &config, &out));
        assert_eq!(code, Some(1), "{text}");
        assert!(stderr.contains(expect), "{text}: {stderr}");
    }
    assert!(!out.exists() && !dir.join("server.lock").exists());
    assert!(!dir.join("logs.sqlite").exists());
}

#[cfg(not(any(feature = "failpoints", feature = "test-mutants")))]
#[test]
fn a_build_without_fault_features_refuses_faults() {
    let temp = Temp::new();
    let (dir, _) = provision(&temp.0);
    let out = temp.0.join("e.jsonl");
    for (text, expect) in [
        (
            r#"{"failpoint":{"signal":"logs","name":"commit_error","at":1}}"#,
            "failpoints feature",
        ),
        (
            r#"{"consumers":{"logs":{"url":"http://127.0.0.1:1/v1/logs","probe":"127.0.0.1:2"}},"mutant":"never_release"}"#,
            "test-mutants feature",
        ),
    ] {
        let config = temp.file("c.json", text);
        let (code, stderr) = run(&serve_args(&dir, "127.0.0.1:0", &config, &out));
        assert_eq!(code, Some(1), "{text}");
        assert!(stderr.contains(expect), "{text}: {stderr}");
    }
    assert!(!out.exists());
}

#[test]
fn a_run_records_its_config_consumers_and_stop_without_secrets() {
    let temp = Temp::new();
    let (dir, token) = provision(&temp.0);
    let (sink, requests) = stub_sink();
    // A probe consumer whose control socket is closed never dispatches.
    let closed = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let config = temp.file(
        "c.json",
        &format!(
            r#"{{"consumers":{{
                 "logs":{{"url":"http://127.0.0.1:{sink}/v1/logs"}},
                 "traces":{{"url":"http://127.0.0.1:{sink}/v1/traces","probe":"127.0.0.1:{closed}"}}}}}}"#
        ),
    );
    let out = temp.0.join("e.jsonl");
    let driver = Driver::start(&dir, &config, &out);
    assert_eq!(status_of(send_log(driver.port, &token)), 200);
    assert_eq!(
        requests.recv_timeout(Duration::from_secs(10)).unwrap(),
        "/v1/logs"
    );

    // The same state directory and the same evidence file are both refused.
    let second = temp.0.join("second.jsonl");
    let (code, stderr) = run(&serve_args(&dir, "127.0.0.1:0", &config, &second));
    assert_eq!(code, Some(1), "{stderr}");
    assert!(stderr.contains("another server"), "{stderr}");
    assert!(!second.exists());

    // Stop only once the stub's 200 is settled.
    wait_for_indexed(driver.port, &token);
    assert_eq!(driver.stop(), Some(0));

    let all = events(&out);
    assert_eq!(all[0]["event"], "start");
    assert_eq!(all[all.len() - 1]["event"], "stop");
    assert_eq!(all[all.len() - 1]["clean"], true);
    assert!(all[all.len() - 1]["samples"].as_u64().unwrap() > 1);
    assert_eq!(all[0]["build"]["failpoints"], cfg!(feature = "failpoints"));
    assert_eq!(
        all[0]["build"]["test_mutants"],
        cfg!(feature = "test-mutants")
    );
    assert_eq!(
        all[0]["config"]["consumers"]["logs"]["attempt_accounting"],
        "legacy"
    );
    assert_eq!(
        all[0]["config"]["consumers"]["traces"]["attempt_accounting"],
        "probe"
    );
    assert_eq!(all[0]["config"]["intake"]["tenant_byte_quota"], 67_108_864);
    assert_eq!(of(&all, "listening").len(), 1);
    assert_eq!(of(&all, "attempts")[0]["attempts"], serde_json::json!([]));
    let exits = of(&all, "consumer_exit");
    assert_eq!(exits.len(), 2);
    for exit in &exits {
        assert_eq!(exit["early"], false);
        assert_eq!(exit["panicked"], false);
    }
    let logs = exits.iter().find(|e| e["signal"] == "logs").unwrap();
    assert_eq!(logs["stats"]["retired"], 1);
    let traces = exits.iter().find(|e| e["signal"] == "traces").unwrap();
    assert_eq!(traces["stats"]["dispatched"], 0);

    let text = std::fs::read_to_string(&out).unwrap();
    assert!(!text.contains(&token) && !text.contains(BODY_MARKER));
    let before = text.clone();
    let (code, _) = run(&serve_args(&dir, "127.0.0.1:0", &config, &out));
    assert_eq!(code, Some(1), "an existing events file is refused");
    assert_eq!(std::fs::read_to_string(&out).unwrap(), before);
}

#[cfg(feature = "failpoints")]
#[test]
fn a_parked_consumer_is_recorded_while_the_driver_keeps_serving() {
    let temp = Temp::new();
    let (dir, token) = provision(&temp.0);
    let (sink, _requests) = stub_sink();
    // The settle is this legacy consumer's first progress commit.
    let config = temp.file(
        "c.json",
        &format!(
            r#"{{"consumers":{{"logs":{{"url":"http://127.0.0.1:{sink}/v1/logs"}}}},
                "failpoint":{{"signal":"logs","name":"progress_commit_error","at":1}}}}"#
        ),
    );
    let out = temp.0.join("e.jsonl");
    let driver = Driver::start(&dir, &config, &out);
    assert_eq!(status_of(send_log(driver.port, &token)), 200);
    let exit = wait_for_event(&out, "consumer_exit");
    assert_eq!(exit["early"], true);
    assert_eq!(exit["stats"]["faulted"], 1);
    // The batch was sent, so the faulted commit was its settle.
    assert_eq!(exit["stats"]["dispatched"], 1);
    assert_eq!(driver.stop(), Some(0));
    let all = events(&out);
    assert_eq!(
        all[0]["config"]["failpoint"]["name"],
        "progress_commit_error"
    );
    assert_eq!(of(&all, "consumer_exit").len(), 1);
}

#[cfg(feature = "failpoints")]
#[test]
fn closing_behind_a_paused_writer_ends_at_the_deadline() {
    let temp = Temp::new();
    let (dir, token) = provision(&temp.0);
    let barrier = temp.0.join("barrier");
    std::fs::create_dir_all(&barrier).unwrap();
    let config = temp.file(
        "c.json",
        &format!(
            r#"{{"failpoint":{{"signal":"logs","name":"after_commit","at":1,"barrier_dir":"{}"}}}}"#,
            barrier.display()
        ),
    );
    let out = temp.0.join("e.jsonl");
    let mut driver = Driver::start(&dir, &config, &out);
    let _held = send_log(driver.port, &token);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !barrier.join("after_commit.reached").exists() {
        assert!(Instant::now() < deadline, "barrier never reached");
        std::thread::sleep(Duration::from_millis(5));
    }
    let asked = Instant::now();
    driver.terminate();
    let status = wait(&mut driver.child, Duration::from_secs(20));
    assert_eq!(status.code(), Some(3));
    assert!(asked.elapsed() >= Duration::from_secs(10));
    let all = events(&out);
    assert_eq!(all[all.len() - 1]["event"], "shutdown_deadline");
    assert!(of(&all, "stop").is_empty());
}
