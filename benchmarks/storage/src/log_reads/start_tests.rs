//! How an attempt starts and ends its processes, with inert shells in the place of `observe`
//! and the store. Each ends by itself after a while, also if a test fails. Nothing here
//! starts a real one.

use super::inventory::run_tool;
use super::run::*;
use super::tests::Scratch;
use super::Root;
use crate::children::{Children, Kind};
use anyhow::{bail, Result};
use serde_json::{json, Value as Json};
use std::{
    io::{Read, Write},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::mpsc::{channel, Receiver},
    time::{Duration, Instant},
};
use tokio::{runtime::Runtime, time::sleep};

/// Longer than any of these may take, and shorter than the shells live.
const WAIT: Duration = Duration::from_secs(15);
const LIVE: &str = "exec /bin/sleep 20";

/// Fail instead of hanging if `test` blocks its thread.
fn bounded(test: impl FnOnce() + Send + 'static) {
    let (done, waiting) = channel();
    let running = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) = waiting.recv_timeout(WAIT) {
        panic!("it blocks");
    }
    running.join().unwrap();
}

/// A program in `root` that is this shell script. Another process writes it, so that no
/// child of a test beside this one holds it open for writing while it is started.
fn program(root: &Root, name: &str, script: &str) -> PathBuf {
    let path = root.path().join(name);
    let mut writer = Command::new("/bin/sh")
        .args(["-c", "cat > \"$1\" && chmod 700 \"$1\"", "sh"])
        .arg(&path)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let text = format!("#!/bin/sh\n{script}\n");
    let mut stdin = writer.stdin.take().unwrap();
    stdin.write_all(text.as_bytes()).unwrap();
    drop(stdin);
    assert!(writer.wait().unwrap().success());
    path
}

/// A line for a script, and word of when it got there and of when every process that has it
/// open is gone. It needs no process number.
fn lifeline(root: &Root) -> (String, Receiver<()>) {
    let path = root.path().join("life");
    let made = Command::new("mkfifo").arg(&path).status().unwrap();
    assert!(made.success());
    let (tell, told) = channel();
    let line = format!("exec 9>'{}'", path.display());
    std::thread::spawn(move || {
        let mut file = std::fs::File::open(path).unwrap();
        let _ = tell.send(());
        file.read_to_end(&mut Vec::new()).unwrap();
        let _ = tell.send(());
    });
    (line, told)
}

fn account(children: &Children, kind: &str) -> Json {
    children.receipt("loki", "failed")["children"][kind].clone()
}

fn one(ended: &str) -> Json {
    json!({"started": 1, "reaped": 1, "ended": [ended]})
}

fn none() -> Json {
    json!({"started": 0, "reaped": 0, "ended": []})
}

/// Silent, or only part of a line: the limit ends the wait, and the process is reaped.
#[test]
fn a_start_that_says_nothing_ends_at_the_limit() {
    for says in ["", "printf 'LISTENING 127'", "printf LISTENING"] {
        bounded(move || {
            let (scratch, children) = (Scratch::new(), Children::default());
            let observe = program(&scratch.0, "stub", &format!("{says}\n{LIVE}"));
            let runtime = Runtime::new().unwrap();
            let limit = Duration::from_millis(700);
            let started = Instant::now();
            let start = serve(&observe, &scratch.0, &children);
            let end = runtime.block_on(within(limit, &children, start));
            let error = end.err().unwrap();
            assert!(error.is::<Deadline>(), "{says}: {error:#}");
            // As `main` asks, through what it adds.
            assert!(error.context("where it was").is::<Deadline>());
            assert!((limit..WAIT / 2).contains(&started.elapsed()));
            assert_eq!(account(&children, "observe"), one("signal 9"), "{says}");
            children.shut_down(runtime, WAIT);
            assert!(!children.clean(), "nobody looked for its descendants");
        });
    }
}

/// The same when it is cancelled: the process itself is gone at once, and nothing is left
/// that reads from it, or the runtime would not end.
#[test]
fn a_cancelled_start_leaves_no_process_and_no_reader() {
    for says in ["", "printf 'LISTENING 127'"] {
        bounded(move || {
            let (scratch, children) = (Scratch::new(), Children::default());
            let (line, life) = lifeline(&scratch.0);
            let observe = program(&scratch.0, "stub", &format!("{line}\n{says}\n{LIVE}"));
            let runtime = Runtime::new().unwrap();
            runtime.block_on(async {
                let start = serve(&observe, &scratch.0, &children);
                tokio::select! {
                    _ = within(WAIT, &children, start) => panic!("it ended"),
                    _ = async { while life.try_recv().is_err() {
                        sleep(Duration::from_millis(5)).await;
                    } } => {}
                }
            });
            assert_eq!(account(&children, "observe"), one("signal 9"));
            assert!(children.is_closed());
            life.recv_timeout(WAIT / 3).expect("it still runs");
            children.shut_down(runtime, WAIT / 3);
        });
    }
}

/// Anything but one whole line with an address is an error at once, which does not repeat it.
#[test]
fn a_start_that_says_something_else_is_refused() {
    let cases = [
        ("exit 0".to_owned(), "exit 0"),
        ("exit 3".into(), "exit 3"),
        ("exit 137".into(), "exit 137"),
        ("kill -KILL $$".into(), "signal 9"),
        ("printf 'LISTENING 127.0.0.1:9'; exit 0".into(), "exit 0"),
        // Closed, and it runs on.
        (format!("exec >/dev/null\n{LIVE}"), "signal 9"),
        (format!("echo SECRET 127.0.0.1:9\n{LIVE}"), "signal 9"),
        (format!("echo LISTENING SECRET\n{LIVE}"), "signal 9"),
        // Never a line, and far more than one.
        (format!("printf '%0100d' 0\n{LIVE}"), "signal 9"),
    ];
    for (script, ended) in cases {
        bounded(move || {
            let (scratch, children) = (Scratch::new(), Children::default());
            let observe = program(&scratch.0, "stub", &script);
            let start = serve(&observe, &scratch.0, &children);
            let end = Runtime::new()
                .unwrap()
                .block_on(within(WAIT, &children, start));
            let error = end.err().unwrap();
            assert!(!error.is::<Deadline>(), "{script}");
            assert!(!format!("{error:?}").contains("SECRET"), "{error:?}");
            assert_eq!(account(&children, "observe"), one(ended), "{script}");
        });
    }
}

#[test]
fn a_line_in_two_parts_is_one_line() {
    bounded(|| {
        let (scratch, children) = (Scratch::new(), Children::default());
        let says = "printf LISTENING; sleep 0.2; echo ' 127.0.0.1:9'";
        let observe = program(&scratch.0, "stub", &format!("{says}\n{LIVE}"));
        let start = async {
            let (mut observe, at) = serve(&observe, &scratch.0, &children).await?;
            assert_eq!(at, "127.0.0.1:9".parse()?);
            assert!(observe.try_wait()?.is_none(), "it runs");
            observe.end()?;
            Ok(())
        };
        let end = Runtime::new()
            .unwrap()
            .block_on(within(WAIT, &children, start));
        end.unwrap();
        assert_eq!(account(&children, "observe"), one("signal 9"));
    });
}

/// `observe` is up, and the store ends, or is never ready. Both are reaped.
#[test]
fn a_store_that_does_not_start_is_reaped_with_observe() {
    for store in ["loki", "clickhouse"] {
        for (script, ended, limit) in [
            ("exit 3", "exit 3", WAIT),
            (LIVE, "signal 9", Duration::from_millis(2000)),
        ] {
            bounded(move || {
                let (scratch, children) = (Scratch::new(), Children::default());
                let observe = format!("echo LISTENING 127.0.0.1:9\n{LIVE}");
                let observe = program(&scratch.0, "observe", &observe);
                let binary = program(&scratch.0, "stub", script);
                // Any file: the stub does not read it.
                let (config, place) = (binary.clone(), scratch.0.path().join("t"));
                let trial = run_store(store, &binary, Some(&config), &observe, &place, &children);
                let end = Runtime::new()
                    .unwrap()
                    .block_on(within(limit, &children, trial));
                let error = end.unwrap_err();
                assert_eq!(error.is::<Deadline>(), limit < WAIT, "{error:#}");
                assert_eq!(account(&children, "observe"), one("signal 9"));
                assert_eq!(account(&children, "store"), one(ended), "{store}");
                let receipt = children.receipt(store, "failed");
                assert_eq!(receipt["descendants"], "unverified");
                assert!(!children.clean());
            });
        }
    }
}

#[test]
fn a_closed_account_starts_nothing() {
    bounded(|| {
        let (scratch, children) = (Scratch::new(), Children::default());
        let observe = program(&scratch.0, "stub", LIVE);
        children.close();
        let place = scratch.0.path().join("t");
        let trial = run_store("clickhouse", &observe, None, &observe, &place, &children);
        let end = Runtime::new()
            .unwrap()
            .block_on(within(WAIT, &children, trial));
        assert!(end.is_err());
        assert_eq!(account(&children, "observe"), none());
        assert_eq!(
            children.receipt("loki", "failed")["descendants"],
            "none_started"
        );
    });
}

/// Cancelled while a helper thread runs a tool: that one is ended and reaped, and the one it
/// would run next does not start.
#[test]
fn a_helper_that_is_left_alone_starts_no_other_tool() {
    bounded(|| {
        let children = Children::default();
        let runtime = Runtime::new().unwrap();
        let (tell, told) = channel();
        runtime.block_on(async {
            let helper = children.clone();
            let trial = async {
                let tools = tokio::task::spawn_blocking(move || {
                    for _ in 0..2 {
                        let arguments = ["20".to_owned()];
                        let run = run_tool(Path::new("/bin/sleep"), &arguments, WAIT, &helper);
                        tell.send(run.unwrap_err().to_string()).unwrap();
                    }
                });
                Ok(tools.await?)
            };
            tokio::select! {
                _ = within(WAIT, &children, trial) => panic!("it ended"),
                _ = async { while account(&children, "tool") == none() {
                    sleep(Duration::from_millis(5)).await;
                } } => {}
            }
        });
        children.shut_down(runtime, WAIT / 3);
        assert_eq!(told.recv().unwrap(), "cancelled");
        assert!(told.recv().unwrap().contains("nothing starts"));
        assert_eq!(account(&children, "tool"), one("signal 9"));
        assert!(children.clean());
    });
}

/// Says whether the account was closed when it went.
struct Last<'a>(&'a Children, &'a std::cell::Cell<Option<bool>>);

impl Drop for Last<'_> {
    fn drop(&mut self) {
        self.1.set(Some(self.0.is_closed()));
    }
}

#[test]
fn the_account_closes_before_the_trial_is_dropped() {
    let runtime = Runtime::new().unwrap();
    let went = std::cell::Cell::new(None);
    let unfinished = |children: &'static Children, panics: bool| {
        let last = Last(children, &went);
        async move {
            let _last = last;
            sleep(Duration::from_millis(20)).await;
            assert!(!panics, "a test");
            std::future::pending::<Result<()>>().await
        }
    };
    let new = || -> &'static Children { Box::leak(Box::default()) };
    let limit = Duration::from_millis(100);
    // At the limit, and when it is dropped from outside.
    let children = new();
    let end = runtime.block_on(within(limit, children, unfinished(children, false)));
    assert!(end.unwrap_err().is::<Deadline>());
    assert_eq!(went.take(), Some(true));
    let children = new();
    runtime.block_on(async {
        let trial = within(WAIT, children, unfinished(children, false));
        tokio::select! { _ = trial => panic!("it ended"), _ = sleep(limit) => {} }
    });
    assert_eq!(went.take(), Some(true));
    let children = new();
    let trial = within(WAIT, children, unfinished(children, true));
    let run = std::panic::AssertUnwindSafe(|| runtime.block_on(trial));
    assert!(std::panic::catch_unwind(run).is_err());
    // Its own things go first then. Nothing else runs beside it, and nothing starts after.
    assert!(went.take().is_some() && children.is_closed());
    // One that fails is over.
    let children = new();
    let fails = async { bail!("a test") };
    assert!(runtime
        .block_on(within::<()>(WAIT, children, fails))
        .is_err());
    assert!(children.is_closed());
}

/// The reader of a tool that is ended at its limit does not stay behind.
#[test]
fn a_tool_over_its_limit_is_reaped() {
    bounded(|| {
        let children = Children::default();
        let run = |script: &str, time| {
            let arguments = ["-c".to_owned(), script.to_owned()];
            let time = Duration::from_millis(time);
            run_tool(Path::new("/bin/sh"), &arguments, time, &children)
        };
        let late = run(LIVE, 100).unwrap_err();
        assert_eq!(late.kind(), std::io::ErrorKind::TimedOut);
        assert!(run("exit 0", 5000).unwrap().success);
        let tool = account(&children, "tool");
        assert_eq!(tool["ended"], json!(["signal 9", "exit 0"]));
        // Started in no other way, so nothing else is missing.
        children.close();
        assert!(children.clean());
        assert!(children
            .spawn(Kind::Tool, &mut Command::new("/usr/bin/true"))
            .is_err());
    });
}
