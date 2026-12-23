//! `p1-bench gen` against a loopback listener that records each request body and
//! replies with a fixed head: the ledger's default shape and the S7b switches.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::mpsc::{channel, Receiver};

const OK: &str = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
const BUSY: &str = "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 7\r\nContent-Length: 0\r\n\r\n";

/// Serve requests until the test process ends.
fn listener(reply: &'static str) -> (String, Receiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut reader = BufReader::new(stream.unwrap());
            let mut length = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
                if line == "\r\n" {
                    break;
                }
            }
            let mut body = vec![0; length];
            reader.read_exact(&mut body).unwrap();
            tx.send(body).unwrap();
            reader.get_mut().write_all(reply.as_bytes()).unwrap();
        }
    });
    (endpoint, rx)
}

/// Run `gen` for 4 records in batches of 2, one request at a time. Returns
/// whether it succeeded, its ledger lines and the bodies it sent.
fn gen(
    name: &str,
    reply: &'static str,
    extra: &[&str],
) -> (bool, Vec<serde_json::Value>, Vec<Vec<u8>>) {
    let ledger = std::env::temp_dir().join(format!("p1-gen-{}-{name}", std::process::id()));
    let _ = std::fs::remove_file(&ledger);
    let (endpoint, bodies) = listener(reply);
    let output = Command::new(env!("CARGO_BIN_EXE_p1-bench"))
        .args(["gen", "--run", "r", "--arm", "b", "--tenant", "a"])
        .args(["--signal", "logs", "--records", "4", "--batch", "2"])
        .args(["--concurrency", "1", "--endpoint", &endpoint, "--ledger"])
        .arg(&ledger)
        .args(extra)
        .output()
        .unwrap();
    let text = std::fs::read_to_string(&ledger).unwrap_or_default();
    let _ = std::fs::remove_file(&ledger);
    let lines = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    (output.status.success(), lines, bodies.try_iter().collect())
}

fn keys(line: &serde_json::Value) -> Vec<&str> {
    line.as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect()
}

fn ranges(lines: &[serde_json::Value]) -> Vec<(u64, u64, Option<u64>)> {
    lines
        .iter()
        .filter(|l| l["kind"] == "result")
        .map(|l| {
            (
                l["first_seq"].as_u64().unwrap(),
                l["last_seq"].as_u64().unwrap(),
                l.get("copy").map(|c| c.as_u64().unwrap()),
            )
        })
        .collect()
}

#[test]
fn defaults_keep_the_ledger_shape() {
    let (ok, lines, bodies) = gen("default", OK, &[]);
    assert!(ok);
    assert_eq!((lines.len(), bodies.len()), (4, 2));
    let mut intent = [
        "arm",
        "first_seq",
        "kind",
        "last_seq",
        "run",
        "scheduled_ns",
        "signal",
        "tenant",
    ];
    let mut result = vec!["http_status", "outcome", "rejected", "reply_ns", "sent_ns"];
    result.extend(intent);
    for pair in lines.chunks(2) {
        let (mut a, mut b) = (keys(&pair[0]), keys(&pair[1]));
        a.sort_unstable();
        b.sort_unstable();
        intent.sort_unstable();
        result.sort_unstable();
        assert_eq!(a, intent);
        assert_eq!(b, result);
    }
    assert_eq!(ranges(&lines), [(1, 2, None), (3, 4, None)]);
}

#[test]
fn first_seq_and_copies_send_the_same_bytes_under_their_own_lines() {
    let (ok, lines, bodies) = gen("copies", OK, &["--first-seq", "11", "--copies", "3"]);
    assert!(ok);
    assert_eq!((lines.len(), bodies.len()), (12, 6));
    let expected: Vec<_> = [(11, 12), (13, 14)]
        .into_iter()
        .flat_map(|(first, last)| (1..=3).map(move |copy| (first, last, Some(copy))))
        .collect();
    assert_eq!(ranges(&lines), expected);
    assert!(lines.iter().all(|l| l.get("copy").is_some()));
    for copies in bodies.chunks(3) {
        assert_eq!((&copies[0], &copies[0]), (&copies[1], &copies[2]));
    }
    assert_ne!(bodies[0], bodies[3]);
}

#[test]
fn retry_after_is_recorded_and_nothing_is_retried() {
    let (ok, lines, bodies) = gen("busy", BUSY, &[]);
    assert!(ok);
    assert_eq!(bodies.len(), 2);
    for line in lines.iter().filter(|l| l["kind"] == "result") {
        assert_eq!(line["retry_after"], "7");
        assert_eq!(line["http_status"], 429);
        assert_eq!(line["outcome"], "unknown");
    }
}

#[test]
fn invalid_switches_send_nothing() {
    for (i, flags) in [
        &["--first-seq", "0"][..],
        &["--copies", "0"],
        &["--first-seq", "9223372036854775807"],
        &["--first-seq", "18446744073709551615"],
        &["--copies", "two"],
        // A switch named without a value must not fall back to 1.
        &["--first-seq"],
        &["--copies"],
        &["--first-seq", "--copies", "2"],
        // In range as a sequence, but its log timestamp overflows.
        &["--first-seq", "18446744073709553"],
        &["--first-seq", "9223372036854775803"],
    ]
    .into_iter()
    .enumerate()
    {
        let (ok, lines, bodies) = gen(&format!("bad-{i}"), OK, flags);
        assert!(!ok, "{flags:?}");
        assert!(lines.is_empty() && bodies.is_empty(), "{flags:?}");
    }
}

#[test]
fn the_last_sequence_whose_timestamps_fit_is_the_limit() {
    // Seed 0: a log record's observed time is `seq * 1_000 + 11`, a span ends
    // at most `seq * 10_000 + 599`. Four records end at `first + 3`.
    for (signal, limit) in [
        ("logs", (u64::MAX - 11) / 1_000),
        ("traces", (u64::MAX - 599) / 10_000),
    ] {
        let fits = (limit - 3).to_string();
        let flags = ["--signal", signal, "--first-seq", &fits];
        let (ok, lines, bodies) = gen(&format!("fits-{signal}"), OK, &flags);
        assert!(ok && bodies.len() == 2, "{signal}");
        assert_eq!(ranges(&lines).last().unwrap().1, limit, "{signal}");

        let over = (limit - 2).to_string();
        let flags = ["--signal", signal, "--first-seq", &over];
        let (ok, lines, bodies) = gen(&format!("over-{signal}"), OK, &flags);
        assert!(!ok && lines.is_empty() && bodies.is_empty(), "{signal}");
    }
}
