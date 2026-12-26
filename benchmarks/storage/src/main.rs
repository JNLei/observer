//! Run the shared suite against a real Loki, then run it again against each
//! negative control. Exits nonzero unless the adapter passes every check, with
//! none unverified, and every control is caught by the check written for it.

use anyhow::{bail, ensure, Context, Result};
use serde_json::json;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};
use storage_bench::controls::{Broken, Fault};
use storage_bench::harness::LokiHarness;
use storage_bench::loki::Loki;
use storage_bench::suite::{self, Config, Report, Verdict};

const USAGE: &str = "usage: storage-bench --bin <loki> --config <loki.yaml> --out <report.json>";

fn arguments() -> Result<[PathBuf; 3]> {
    let mut found: [Option<PathBuf>; 3] = [None, None, None];
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let slot = match flag.as_str() {
            "--bin" => 0,
            "--config" => 1,
            "--out" => 2,
            _ => bail!("unknown argument {flag}; {USAGE}"),
        };
        found[slot] = Some(args.next().context(USAGE)?.into());
    }
    let [Some(bin), Some(config), Some(out)] = found else {
        bail!(USAGE);
    };
    Ok([bin, config, out])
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

#[tokio::main]
async fn main() -> Result<()> {
    let [binary, config, out] = arguments()?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    // Short, because a Unix socket path has to fit in about 100 bytes.
    let directory = std::env::temp_dir().join(format!("obs-st-{}", std::process::id()));
    let mut harness = LokiHarness::start(&binary, &config, &directory).await?;
    let loki = Loki::new(harness.socket());
    // Inside Loki's 48h age limit.
    let mut suite_config = Config {
        namespace: format!("s{}", now.as_secs()),
        seed: 42,
        time_base_ns: u64::try_from(now.as_nanos())? - 3_600_000_000_000,
    };

    let adapter = suite::run(&loki, &mut harness, &suite_config).await;
    print("loki-logs", &adapter);
    let mut ok = adapter.passed();

    let mut controls = Vec::new();
    let namespace = suite_config.namespace.clone();
    for (index, fault) in Fault::ALL.into_iter().enumerate() {
        suite_config.namespace = format!("{namespace}-c{index}");
        let broken = Broken::new(&loki, fault);
        let report = suite::run(&broken, &mut harness, &suite_config).await;
        print(&format!("control {fault:?}"), &report);
        let caught = fault.caught_in(&report);
        println!(
            "control {fault:?}: {} at {} ({:?})",
            if caught { "caught" } else { "NOT CAUGHT" },
            fault.caught_by(),
            fault.cause()
        );
        ok &= caught;
        controls.push(json!({
            "fault": format!("{fault:?}"),
            "expected_failure": fault.caught_by(),
            "expected_cause": fault.cause(),
            "caught": caught,
            "outcomes": report.outcomes,
        }));
    }

    let document = json!({"passed": ok, "adapter": adapter, "controls": controls});
    std::fs::write(&out, format!("{:#}\n", document))?;
    drop(harness);
    ensure!(
        ok,
        "failed; Loki's data and log are in {}",
        directory.display()
    );
    std::fs::remove_dir_all(&directory)?;
    println!("passed; report in {}", out.display());
    Ok(())
}
