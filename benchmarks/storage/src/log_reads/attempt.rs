//! One attempt over one store, from before its first process until its receipt is written. It
//! can be cancelled all that time.

use super::run::{run, Deadline};
use crate::children::Children;
use anyhow::{anyhow, ensure, Context, Result};
use serde_json::Value as Json;
use std::{
    fs::OpenOptions,
    future::Future,
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::mpsc,
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    signal::unix::{signal, SignalKind},
    sync::{mpsc as asks, oneshot},
    time::timeout,
};

/// How long the helpers of a cancelled trial may take before the cleanup counts as failed.
const HELPER_TIME: Duration = Duration::from_secs(25);
/// How long a signal that was sent may take to be noticed.
const NOTICE: Duration = Duration::from_millis(10);

/// Waits for SIGTERM and SIGINT on a thread and a runtime of its own. Once there are handlers, a
/// signal that nobody waits for is lost, and the trial's runtime ends before the outcome is
/// known. The thread ends when this is dropped.
pub(super) struct Listener(asks::UnboundedSender<mpsc::Sender<Option<&'static str>>>);

impl Listener {
    /// The first signal closes the account at once, also while the trial's thread is busy, and
    /// then ends the receiver.
    pub fn start(children: &Children) -> Result<(Self, oneshot::Receiver<()>)> {
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let (mut terminate, mut interrupt) = {
            let _inside = runtime.enter();
            let terminate = signal(SignalKind::terminate())?;
            (terminate, signal(SignalKind::interrupt())?)
        };
        let (ask, mut asked) = asks::unbounded_channel::<mpsc::Sender<_>>();
        let (tell, told) = oneshot::channel();
        let children = children.clone();
        let listening = async move {
            let mut next = async || {
                tokio::select! {
                    _ = terminate.recv() => "SIGTERM",
                    _ = interrupt.recv() => "SIGINT",
                }
            };
            let (mut first, mut tell) = (None, Some(tell));
            loop {
                let (name, answer) = tokio::select! {
                    biased;
                    name = next() => (Some(name), None),
                    answer = asked.recv() => match answer {
                        Some(answer) => (timeout(NOTICE, next()).await.ok(), Some(answer)),
                        None => return,
                    },
                };
                first = first.or(name);
                if first.is_some() {
                    children.close();
                    // Told once. Whoever does not listen any more asks.
                    let _ = tell.take().map(|tell: oneshot::Sender<()>| tell.send(()));
                }
                if let Some(answer) = answer {
                    let _ = answer.send(first);
                }
            }
        };
        std::thread::Builder::new().spawn(move || runtime.block_on(listening))?;
        Ok((Listener(ask), told))
    }

    /// The first signal of those sent until now.
    fn now(&self) -> Option<&'static str> {
        let (answer, answered) = mpsc::channel();
        let _ = self.0.send(answer);
        answered.recv().unwrap_or(Some("the loss of its listener"))
    }
}

/// The draft log reads over one store, in a new `directory`, with a report at `out` if they
/// passed and a receipt at `receipt` in any case, which must be new. Every process that it
/// started itself is reaped when this returns, or it does not return: a limit that passes makes
/// it fail, and not stop waiting. False if a signal came after the receipt said otherwise.
pub fn attempt(
    store: &str,
    binary: &Path,
    config: Option<&Path>,
    observe: &Path,
    directory: &Path,
    out: &Path,
    receipt: &Path,
) -> Result<bool> {
    let children = Children::default();
    let trial = run(store, binary, config, observe, directory, &children);
    conclude(store, &children, trial, directory, out, |account| {
        let mut options = OpenOptions::new();
        let file = options.write(true).create_new(true).mode(0o600);
        let mut file = file.open(receipt).context("the cleanup receipt")?;
        writeln!(file, "{account}")?;
        Ok(file.sync_all()?)
    })
}

/// Run `trial` and end everything it started. The receipt comes last, through `record`, so
/// there is none after a panic or a SIGKILL.
fn conclude(
    store: &str,
    children: &Children,
    trial: impl Future<Output = Result<Json>>,
    directory: &Path,
    out: &Path,
    record: impl FnOnce(&Json) -> Result<()>,
) -> Result<bool> {
    let runtime = Runtime::new()?;
    let (listener, told) = Listener::start(children)?;
    let done = runtime.block_on(async {
        // Cancelled from outside, drop the trial, which ends the processes it started.
        tokio::select! {
            biased;
            _ = told => Err(anyhow!("cancelled")),
            document = trial => document,
        }
    });
    children.shut_down(runtime, HELPER_TIME);
    let done = done
        .and_then(|document| {
            ensure!(listener.now().is_none(), "cancelled");
            ensure!(children.clean(), "the cleanup was not confirmed");
            Ok(document)
        })
        .with_context(|| format!("what there was is in {}", directory.display()))
        .and_then(|document| {
            std::fs::write(out, format!("{document:#}\n"))?;
            Ok(std::fs::remove_dir_all(directory)?)
        });
    let cancelled = listener.now();
    let outcome = match &done {
        _ if cancelled.is_some() => "cancelled",
        Ok(()) => "passed",
        Err(error) if error.is::<Deadline>() => "deadline",
        Err(_) => "failed",
    };
    record(&children.receipt(store, outcome))?;
    if let Some(name) = cancelled {
        let done = done.and_then(|()| Err(anyhow!("it was over")));
        return done.with_context(|| format!("cancelled by {name}"));
    }
    if let Some(name) = listener.now() {
        let what = format!("log reads: cancelled by {name} after the receipt: {done:?}");
        let _ = writeln!(io::stderr(), "{what}");
        return Ok(false);
    }
    done?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::children::{tests::alone, Kind};
    use serde_json::json;
    use std::{
        cell::RefCell,
        path::PathBuf,
        process::{Command, Stdio},
    };

    /// To this process, which runs one test alone and has the handlers.
    fn signal_self(name: &str) {
        let me = std::process::id().to_string();
        let sent = Command::new("/bin/kill").args([name, &me]).status();
        assert!(sent.unwrap().success());
    }

    /// A trial that holds, or fails before it starts anything. Its children have ended.
    async fn trial(children: &Children, holds: bool) -> Result<Json> {
        ensure!(holds, "a test");
        for kind in [Kind::Observe, Kind::Store] {
            children
                .spawn(kind, &mut Command::new("/usr/bin/true"))?
                .end()?;
        }
        children.no_descendants();
        Ok(json!({"passed": true}))
    }

    struct Ended {
        result: Result<bool>,
        receipt: Json,
        directory: bool,
    }

    /// `out` in a new directory, and what comes while the receipt is written.
    fn ended(name: &str, holds: bool, out: &Path, then: impl FnOnce()) -> Ended {
        let directory = scratch(name);
        let (children, receipt) = (Children::default(), RefCell::new(Json::Null));
        let trial = trial(&children, holds);
        let result = conclude("loki", &children, trial, &directory, out, |account| {
            *receipt.borrow_mut() = account.clone();
            then();
            Ok(())
        });
        let there = directory.exists();
        let _ = std::fs::remove_dir_all(&directory);
        Ended {
            result,
            receipt: receipt.into_inner(),
            directory: there,
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let name = format!("obs-at-{}-{name}", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir(&path).unwrap();
        path
    }

    #[test]
    fn a_signal_counts_until_the_receipt_is_written() {
        let name = "log_reads::attempt::tests::a_signal_counts_until_the_receipt_is_written";
        if !alone(name, Stdio::inherit()) {
            return;
        }
        let place = scratch("out");
        // Nothing comes.
        let out = place.join("report");
        let quiet = ended("quiet", true, &out, || ());
        assert!(quiet.result.unwrap() && out.exists() && !quiet.directory);
        assert_eq!(quiet.receipt["outcome"], "passed");
        let quiet = ended("fails", false, &out, || ());
        assert!(quiet.result.is_err() && quiet.directory);
        assert_eq!(quiet.receipt["outcome"], "failed");
        assert_eq!(quiet.receipt["descendants"], "none_started");
        for signal in ["-TERM", "-INT"] {
            // The trial's thread is busy, and nothing may start already.
            let children = Children::default();
            let (directory, closed) = (scratch("busy"), RefCell::new(false));
            let busy = async {
                signal_self(signal);
                let began = std::time::Instant::now();
                while !children.is_closed() && began.elapsed() < HELPER_TIME / 5 {
                    std::thread::sleep(Duration::from_millis(1));
                }
                *closed.borrow_mut() = children.is_closed();
                Ok(Json::Null)
            };
            let out = place.join("busy");
            let result = conclude("loki", &children, busy, &directory, &out, |_| Ok(()));
            assert!(result.is_err() && *closed.borrow(), "{signal}");
            std::fs::remove_dir_all(directory).unwrap();
            // The trial has passed and its runtime is gone, and the report is being written:
            // opening the pipe waits for its reader.
            let pipe = place.join(format!("pipe{signal}"));
            let made = Command::new("mkfifo").arg(&pipe).status().unwrap();
            assert!(made.success());
            let reader = pipe.clone();
            let reading = std::thread::spawn(move || {
                let mut file = std::fs::File::open(reader).unwrap();
                signal_self(signal);
                io::copy(&mut file, &mut io::sink()).unwrap();
            });
            let late = ended("report", true, &pipe, || ());
            reading.join().unwrap();
            let error = format!("{:#}", late.result.unwrap_err());
            assert!(error.starts_with("cancelled by SIG"), "{error}");
            assert_eq!(late.receipt["outcome"], "cancelled", "{signal}");
            // While the receipt is written, which cannot say so any more.
            for (holds, outcome) in [(true, "passed"), (false, "failed")] {
                let out = place.join(format!("{outcome}{signal}"));
                let late = ended("receipt", holds, &out, || signal_self(signal));
                assert!(!late.result.unwrap(), "{signal} {outcome}");
                assert_eq!(late.receipt["outcome"], outcome);
            }
        }
        std::fs::remove_dir_all(place).unwrap();
    }
}
