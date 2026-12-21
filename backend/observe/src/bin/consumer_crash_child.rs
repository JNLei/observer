//! Test-only child for the S4b crash test (`lost_reply_crash_then_offline_revoke`).
//!
//! It opens the provisioned signal log with the `MarkAfterCommit` pause
//! failpoint, runs the logs consumer against a lost-reply sink, and pauses on
//! the writer thread after the first-ambiguous mark commits but before the
//! reply. The parent waits for the barrier file and SIGKILLs the process
//! between the durable mark and the consumer's retry, so the flags survive the
//! crash. Built only with the `failpoints` feature.

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_observe::consumer::{self, ConsumerConfig, Signal};
use observer_observe::ingest::App;
use observer_observe::Config;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert_eq!(args.len(), 4, "usage: dir sink_url barrier_dir");
    let dir = PathBuf::from(&args[1]);
    let sink_url = args[2].clone();
    let barrier_dir = PathBuf::from(&args[3]);

    let mark_fp = FailpointConfig::at(Failpoint::MarkAfterCommit, 1).with_barrier(barrier_dir);
    let app = Arc::new(
        App::open_with_failpoint(&dir, Config::default(), Some(mark_fp), None)
            .expect("open app with mark failpoint"),
    );

    let consumer_cfg = ConsumerConfig {
        poll_interval: Duration::from_millis(2),
        backoff_min: Duration::from_millis(2),
        backoff_max: Duration::from_millis(10),
        request_timeout: Duration::from_millis(300),
        ..ConsumerConfig::default()
    };

    let rt = tokio::runtime::Runtime::new().expect("runtime");
    rt.block_on(async {
        let (_tx, rx) = watch::channel(false);
        let stats = consumer::run(
            Signal::Logs,
            app.logs().clone(),
            app.authority().clone(),
            sink_url,
            consumer_cfg,
            rx,
        )
        .await;
        eprintln!("{stats:?}");
    });
}
