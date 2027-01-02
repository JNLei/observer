//! Run the shared suite against a real store, then run it again against each
//! negative control. ClickHouse, VictoriaTraces and the exploratory bbolt arm
//! also get the proofs the suite cannot make.
//! Exits nonzero unless every check passes (durability may be unverified), every
//! control that applies is caught by the check written for it, and every proof
//! holds.

use anyhow::{anyhow, bail, ensure, Context, Result};
use serde_json::{json, Value as Json};
use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use storage_bench::bbolt_proofs;
use storage_bench::bbolt_server::BboltServer;
use storage_bench::children::Children;
use storage_bench::clickhouse_proofs;
use storage_bench::clickhouse_server::ClickHouseServer;
use storage_bench::contract::Adapter;
use storage_bench::controls::{Broken, Fault, SpansOnly};
use storage_bench::harness::LokiHarness;
use storage_bench::log_reads::run::{self as log_reads_run, Deadline};
use storage_bench::loki::Loki;
use storage_bench::suite::{self, Config, Harness, Report, Verdict};
use storage_bench::victoriatraces_proofs;
use storage_bench::victoriatraces_server::VictoriaTracesServer;
use tokio::runtime::Runtime;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::oneshot;

const USAGE: &str =
    "usage: storage-bench --store loki|clickhouse|victoriatraces|bbolt --bin <server> \
                     [--config <loki.yaml>] \
                     [--recovery | --retrieval [--time-base-ns <ns>]] --out <report.json>\n\
       storage-bench --store bbolt --bin <server> --proofs-only <new directory>\n\
       storage-bench --store loki|clickhouse --bin <server> [--config <loki.yaml>] \
                     --log-reads <observe> --cleanup <new receipt.json> --out <report.json>";

/// How long the helpers of cancelled log reads may take before the cleanup counts as failed.
const HELPER_TIME: Duration = Duration::from_secs(25);

struct Arguments {
    store: String,
    binary: PathBuf,
    config: Option<PathBuf>,
    out: PathBuf,
    recovery: bool,
    retrieval: bool,
    time_base_ns: Option<u64>,
    /// The attempt location of the bbolt proofs alone.
    proofs_only: Option<PathBuf>,
    /// The `observe` binary of the draft log reads.
    log_reads: Option<PathBuf>,
    /// Where the account of their processes goes.
    cleanup: Option<PathBuf>,
}

fn arguments() -> Result<Arguments> {
    let (mut store, mut binary, mut config, mut out) = (None, None, None, None);
    let (mut recovery, mut retrieval, mut time_base_ns) = (false, false, None);
    let (mut proofs_only, mut log_reads, mut cleanup) = (None, None, None);
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--recovery" {
            recovery = true;
            continue;
        }
        if flag == "--retrieval" {
            retrieval = true;
            continue;
        }
        let value = args.next().context(USAGE)?;
        match flag.as_str() {
            "--store" => store = Some(value),
            "--bin" => binary = Some(PathBuf::from(value)),
            "--config" => config = Some(PathBuf::from(value)),
            "--out" => out = Some(PathBuf::from(value)),
            "--time-base-ns" => time_base_ns = Some(value.parse().context(USAGE)?),
            "--proofs-only" => proofs_only = Some(PathBuf::from(value)),
            "--log-reads" => log_reads = Some(PathBuf::from(value)),
            "--cleanup" => cleanup = Some(PathBuf::from(value)),
            _ => bail!("unknown argument {flag}; {USAGE}"),
        }
    }
    if let Some(location) = &proofs_only {
        ensure!(
            store.as_deref() == Some("bbolt")
                && out.is_none()
                && config.is_none()
                && !recovery
                && !retrieval
                && time_base_ns.is_none(),
            USAGE
        );
        out = Some(location.join("report.json"));
    }
    let (Some(store), Some(binary), Some(out)) = (store, binary, out) else {
        bail!(USAGE);
    };
    ensure!(
        !(recovery && retrieval) && (retrieval || time_base_ns.is_none()),
        USAGE
    );
    ensure!(
        log_reads.is_none() || !(recovery || retrieval || proofs_only.is_some()),
        USAGE
    );
    ensure!(log_reads.is_some() == cleanup.is_some(), USAGE);
    Ok(Arguments {
        store,
        binary,
        config,
        out,
        recovery,
        retrieval,
        time_base_ns,
        proofs_only,
        log_reads,
        cleanup,
    })
}

fn print(label: &str, report: &Report) {
    println!("== {label}");
    for outcome in &report.outcomes {
        let verdict = match outcome.verdict {
            Verdict::Pass => "PASS",
            Verdict::Fail => "FAIL",
            Verdict::Unverified => "UNVERIFIED",
        };
        println!("{verdict:<10} {:<18} {}", outcome.check, outcome.detail);
    }
}

/// The adapter, then each control. Returns whether all of it was accepted.
async fn trial<A: Adapter, H: Harness>(
    adapter: &A,
    harness: &mut H,
    mut config: Config,
) -> (bool, Report, Vec<Json>) {
    let report = suite::run(adapter, harness, &config).await;
    let declared = adapter.declarations();
    print(declared.adapter, &report);
    let mut ok = report.accepted();

    let mut controls = Vec::new();
    let namespace = config.namespace.clone();
    for (index, fault) in Fault::ALL.into_iter().enumerate() {
        if !fault.applies(&declared) {
            println!("control {fault:?}: not applicable to these declarations");
            controls.push(json!({"fault": format!("{fault:?}"), "applies": false}));
            continue;
        }
        config.namespace = format!("{namespace}-c{index}");
        let broken = Broken::new(adapter, fault);
        let run = suite::run(&broken, harness, &config).await;
        print(&format!("control {fault:?}"), &run);
        let caught = fault.caught_in(&run);
        println!(
            "control {fault:?}: {} at {} ({:?})",
            if caught { "caught" } else { "NOT CAUGHT" },
            fault.caught_by(),
            fault.cause()
        );
        ok &= caught;
        controls.push(json!({
            "fault": format!("{fault:?}"),
            "applies": true,
            "expected_failure": fault.caught_by(),
            "expected_cause": fault.cause(),
            "caught": caught,
            "outcomes": run.outcomes,
        }));
    }
    (ok, report, controls)
}

/// Short, because a Unix socket path has to fit in about 100 bytes.
fn directory() -> PathBuf {
    std::env::temp_dir().join(format!("obs-st-{}", std::process::id()))
}

fn main() -> Result<()> {
    let arguments = arguments()?;
    let runtime = Runtime::new()?;
    match (&arguments.log_reads, &arguments.cleanup) {
        (Some(observe), Some(receipt)) => log_reads(runtime, &arguments, observe, receipt),
        _ => runtime.block_on(run(arguments)),
    }
}

/// The draft log reads over one store. Nothing it started is left when this returns, or it has
/// not returned: a limit that passes makes it fail, and not stop waiting. The receipt says so,
/// and is written last, so there is none after a panic or a SIGKILL.
fn log_reads(
    runtime: Runtime,
    arguments: &Arguments,
    observe: &Path,
    receipt: &Path,
) -> Result<()> {
    let (directory, children) = (directory(), Children::default());
    let cancelled = Arc::new(OnceLock::new());
    let trial = runtime.block_on(async {
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        let (tell, told) = oneshot::channel::<()>();
        let (by, closes) = (cancelled.clone(), children.clone());
        // On a thread of its own, so that nothing starts any more even while the trial's
        // thread is busy.
        tokio::spawn(async move {
            let name = tokio::select! {
                _ = terminate.recv() => "SIGTERM",
                _ = interrupt.recv() => "SIGINT",
            };
            let _ = by.set(name);
            closes.close();
            let _ = tell.send(());
        });
        let trial = log_reads_run::run(
            &arguments.store,
            &arguments.binary,
            arguments.config.as_deref(),
            observe,
            &directory,
            &children,
        );
        // Cancelled from outside, drop the run, which ends the processes it started.
        tokio::select! {
            biased;
            _ = told => Err(anyhow!("cancelled")),
            document = trial => document,
        }
    });
    children.shut_down(runtime, HELPER_TIME);
    let cancelled = cancelled.get();
    let done = trial
        .and_then(|document| {
            ensure!(cancelled.is_none(), "cancelled");
            ensure!(children.clean(), "the cleanup was not confirmed");
            Ok(document)
        })
        .with_context(|| format!("what there was is in {}", directory.display()))
        .and_then(|document| {
            std::fs::write(&arguments.out, format!("{document:#}\n"))?;
            Ok(std::fs::remove_dir_all(&directory)?)
        });
    let outcome = match &done {
        _ if cancelled.is_some() => "cancelled",
        Ok(()) => "passed",
        Err(error) if error.is::<Deadline>() => "deadline",
        Err(_) => "failed",
    };
    let account = children.receipt(&arguments.store, outcome);
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(receipt)
        .context("the cleanup receipt")?;
    writeln!(file, "{account}")?;
    file.sync_all()?;
    if let Some(name) = cancelled {
        return done.with_context(|| format!("cancelled by {name}"));
    }
    done?;
    println!("log reads passed; report in {}", arguments.out.display());
    Ok(())
}

async fn run(arguments: Arguments) -> Result<()> {
    if let Some(location) = &arguments.proofs_only {
        let passed = bbolt_proofs::proofs_only(&arguments.binary, location).await?;
        ensure!(passed, "proofs failed; see {}", location.display());
        println!("proofs passed; report in {}", arguments.out.display());
        return Ok(());
    }
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let directory = directory();
    if arguments.recovery {
        let document = storage_bench::recovery::run(
            &arguments.store,
            &arguments.binary,
            arguments.config.as_deref(),
            &directory,
        )
        .await?;
        std::fs::write(&arguments.out, format!("{document:#}\n"))?;
        ensure!(
            document["passed"] == true,
            "recovery failed; see {} and {}",
            arguments.out.display(),
            directory.display()
        );
        std::fs::remove_dir_all(&directory)?;
        println!("recovery passed; report in {}", arguments.out.display());
        return Ok(());
    }
    let mut spans_only = Json::Null;
    let mut bbolt = Json::Null;
    let config = Config {
        namespace: format!("s{}", now.as_secs()),
        seed: 42,
        // Inside Loki's 48h age limit.
        time_base_ns: u64::try_from(now.as_nanos())? - 3_600_000_000_000,
        settle_wait: Duration::from_secs(30),
    };

    if arguments.retrieval {
        let config = Config {
            time_base_ns: arguments.time_base_ns.unwrap_or(config.time_base_ns),
            ..config
        };
        let document = storage_bench::trace_record::run(
            &arguments.store,
            &arguments.binary,
            arguments.config.as_deref(),
            &directory,
            &config,
        )
        .await
        .map_err(|error| {
            // A run refused before its store started left nothing to look at.
            if directory.exists() {
                error.context(format!(
                    "the store's data and log are in {}",
                    directory.display()
                ))
            } else {
                error
            }
        })?;
        std::fs::write(&arguments.out, format!("{document:#}\n"))?;
        std::fs::remove_dir_all(&directory)?;
        println!("retrieval passed; report in {}", arguments.out.display());
        return Ok(());
    }

    let (mut ok, report, controls, proofs) = match arguments.store.as_str() {
        "loki" => {
            let loki_config = arguments.config.context(USAGE)?;
            let mut harness =
                LokiHarness::start(&arguments.binary, &loki_config, &directory).await?;
            let loki = Loki::new(harness.socket());
            let (ok, report, controls) = trial(&loki, &mut harness, config).await;
            (ok, report, controls, Vec::new())
        }
        "clickhouse" => {
            let mut server = ClickHouseServer::start(&arguments.binary, &directory).await?;
            let adapter = server.adapter();
            // The core checks run on the first declared signal, so logs. Run
            // them and their controls on spans as well.
            let spans_config = Config {
                namespace: format!("{}-spans", config.namespace),
                ..config
            };
            let (mut ok, report, controls) = trial(&adapter, &mut server, config).await;
            println!("== clickhouse seen as spans only");
            let spans = SpansOnly(&adapter);
            let (spans_ok, spans_report, spans_controls) =
                trial(&spans, &mut server, spans_config).await;
            ok &= spans_ok;
            spans_only = json!({"adapter": spans_report, "controls": spans_controls});
            println!("== clickhouse proofs");
            let proofs = clickhouse_proofs::run(&mut server).await;
            (ok, report, controls, proofs)
        }
        "bbolt" => {
            let mut server = BboltServer::start(&arguments.binary, &directory).await?;
            let adapter = server.adapter();
            // As for ClickHouse: the core checks and controls on logs, then on
            // spans.
            let spans_config = Config {
                namespace: format!("{}-spans", config.namespace),
                ..config
            };
            let (mut ok, report, controls) = trial(&adapter, &mut server, config).await;
            println!("== bbolt seen as spans only");
            let spans = SpansOnly(&adapter);
            let (spans_ok, spans_report, spans_controls) =
                trial(&spans, &mut server, spans_config).await;
            ok &= spans_ok;
            spans_only = json!({"adapter": spans_report, "controls": spans_controls});
            println!("== bbolt proofs");
            let (proofs, evidence) = bbolt_proofs::run(&arguments.binary, &directory).await;
            bbolt = evidence;
            (ok, report, controls, proofs)
        }
        "victoriatraces" => {
            let mut server = VictoriaTracesServer::start(&arguments.binary, &directory).await?;
            let adapter = server.adapter();
            let (ok, report, controls) = trial(&adapter, &mut server, config).await;
            println!("== victoriatraces proofs");
            let proofs = victoriatraces_proofs::run(&mut server).await;
            (ok, report, controls, proofs)
        }
        other => bail!("unknown store {other}; {USAGE}"),
    };
    for proof in &proofs {
        let verdict = if proof.passed { "PASS" } else { "FAIL" };
        println!("{verdict:<10} {:<24} {}", proof.name, proof.detail);
        ok &= proof.passed;
    }

    let unverified: Vec<&str> = report
        .outcomes
        .iter()
        .filter(|o| o.verdict == Verdict::Unverified)
        .map(|o| o.check)
        .collect();
    let document = json!({
        "accepted": ok,
        "all_checks_passed": report.passed(),
        "unverified": unverified,
        "adapter": report,
        "controls": controls,
        "proofs": proofs,
        "spans_only": spans_only,
        "bbolt": bbolt,
    });
    std::fs::write(&arguments.out, format!("{:#}\n", document))?;
    ensure!(
        ok,
        "failed; the store's data and log are in {}",
        directory.display()
    );
    std::fs::remove_dir_all(&directory)?;
    println!(
        "accepted{}; report in {}",
        if unverified.is_empty() {
            String::new()
        } else {
            format!(" with UNVERIFIED {}", unverified.join(", "))
        },
        arguments.out.display()
    );
    Ok(())
}
