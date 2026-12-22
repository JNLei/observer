//! Test-only child for the S4b crash test (`MarkAfterCommit`) and the S6c
//! restart crash tests (`BeginAttemptsAfterCommit`, `EndAttemptsAfterCommit`).
//!
//! It opens the provisioned signal log with a pause failpoint, runs the logs
//! consumer, and pauses on the writer thread after the named commit. The parent
//! waits for the barrier file and SIGKILLs the process, leaving the durable
//! state for the in-process reconciliation phase. Built only with the
//! `failpoints` feature.
//!
//! The 4-arg S4b form (`dir sink_url barrier_dir`) is unchanged: `MarkAfterCommit`
//! in legacy mode. Optional `--probe <addr>` selects Probe mode; optional
//! `--kill-point <name>` overrides the pause failpoint (default
//! `begin_attempts_after_commit`); `--orphan-max`, `--orphan-per-tenant` and
//! `--max-in-flight` set the S6c changed limits. Optional `--stamp-identity
//! true` stamps the tenant/record identity (test-only, so the synthetic sink can
//! route per-tenant modes and record per-record deliveries); off by default so
//! existing callers are unchanged. Optional `--trigger-at N` fires the failpoint
//! on its N-th occurrence (default 1); an error failpoint (for example
//! `progress_commit_error`) faults the partition, the consumer parks and the
//! process exits on its own instead of pausing.

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_observe::consumer::{self, AttemptAccounting, ConsumerConfig, Signal};
use observer_observe::ingest::App;
use observer_observe::Config;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

fn main() {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    assert!(args.len() >= 3, "usage: dir sink_url barrier_dir [--probe ADDR] [--kill-point NAME] [--orphan-max N] [--orphan-per-tenant N] [--max-in-flight N] [--stamp-identity BOOL] [--trigger-at N]");
    let dir = PathBuf::from(args.remove(0));
    let sink_url = args.remove(0);
    let barrier_dir = PathBuf::from(args.remove(0));

    let mut probe_addr: Option<SocketAddr> = None;
    let mut kill_point = if args.contains(&"--probe".to_string()) {
        "begin_attempts_after_commit"
    } else {
        "mark_after_commit"
    }
    .to_string();
    let mut orphan_max = 8usize;
    let mut orphan_per_tenant = 2usize;
    let mut max_in_flight = 4usize;
    let mut stamp_identity = false;
    let mut trigger_at = 1u64;

    let mut it = args.iter();
    while let Some(key) = it.next() {
        let value = it.next().expect("flag value");
        match key.as_str() {
            "--probe" => probe_addr = Some(value.parse().expect("probe address")),
            "--kill-point" => kill_point = value.clone(),
            "--orphan-max" => orphan_max = value.parse().expect("orphan-max"),
            "--orphan-per-tenant" => orphan_per_tenant = value.parse().expect("orphan-per-tenant"),
            "--max-in-flight" => max_in_flight = value.parse().expect("max-in-flight"),
            "--stamp-identity" => stamp_identity = value.parse().expect("stamp-identity"),
            "--trigger-at" => trigger_at = value.parse().expect("trigger-at"),
            other => panic!("unknown flag: {other}"),
        }
    }

    let point = Failpoint::from_name(&kill_point).expect("valid kill-point name");
    let fp = FailpointConfig::at(point, trigger_at).with_barrier(barrier_dir);
    let app = Arc::new(
        App::open_with_failpoint(&dir, Config::default(), Some(fp), None)
            .expect("open app with failpoint"),
    );

    let attempt_accounting = match probe_addr {
        Some(addr) => AttemptAccounting::Probe { probe_addr: addr },
        None => AttemptAccounting::Legacy,
    };

    let consumer_cfg = ConsumerConfig {
        poll_interval: Duration::from_millis(2),
        backoff_min: Duration::from_millis(2),
        backoff_max: Duration::from_millis(10),
        request_timeout: Duration::from_millis(300),
        attempt_accounting,
        orphan_max,
        orphan_per_tenant_max: orphan_per_tenant,
        max_in_flight,
        stamp_identity,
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
