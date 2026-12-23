//! p1-observe: the benchmark-only S7c driver. It is **not** a shipped binary,
//! and results taken through it describe the Observer library under a declared
//! configuration, never the `observer-observe` product.
//!
//! ```text
//! p1-observe serve --dir D --listen 127.0.0.1:P --config C.json --events E.jsonl
//! ```
//!
//! `D` is an absolute state directory made by `observer-observe init`; tenants
//! and credentials are provisioned over the HTTP API as usual. `E` must not
//! exist: use a new file for every start.
//!
//! # Config
//!
//! Every key is optional except a consumer's `url`; `{}` is intake only, with
//! the library defaults. `OBSERVE_*` environment variables are not read.
//!
//! ```json
//! {"intake": {"tenant_byte_quota": 262144, "global_byte_quota": 524288,
//!             "synthetic_spans": true, "no_redact": true,
//!             "visibility": {"logs": "sync", "traces": "sync"}},
//!  "consumers": {"logs": {"url": "http://127.0.0.1:S/v1/logs",
//!                         "probe": "127.0.0.1:C", "stamp_identity": true,
//!                         "request_timeout_ms": 250, "backoff_min_ms": 10,
//!                         "backoff_max_ms": 200, "probe_timeout_ms": 250}},
//!  "attempt_sampler_ms": 5,
//!  "failpoint": {"signal": "logs", "name": "progress_commit_error", "at": 4},
//!  "mutant": null}
//! ```
//!
//! `probe` selects probe accounting. `failpoint` (`at` or `first_n`, and
//! `barrier_dir` for a pause) and `mutant` need a debug build with the
//! `failpoints` or `test-mutants` feature of this package.
//!
//! # Evidence
//!
//! `start` (effective config, build features), `listening`, `attempts` (the
//! whole set of both signals, on each change), `sampler_error`, `consumer_exit`
//! (with `ConsumerStats`), `intake_exit`, `shutdown_deadline` and `stop`. No
//! credential, payload, tenant name or record content is written.
//!
//! An attempt that begins and ends between two samples is not seen, and
//! `ConsumerStats` exists only once its consumer has returned, so a killed run
//! has none.
//!
//! # Exit
//!
//! 0 after SIGTERM or SIGINT with everything closed and `stop` written; 1 when
//! the arguments, config, state directory or events path are refused; 2 when
//! opening, serving or writing evidence failed; 3 when closing outlasted its
//! deadline. A parked consumer is evidence, not an exit.

mod config;
mod events;

use config::{signal_name, Consumer, Features, Settings};
use events::Events;
use observer_ingest_log::IngestLog;
use observer_observe::{
    authority::Authority,
    build_runtime,
    consumer::{self, ConsumerStats},
    ingest::{self, App},
    now_ns,
};
use serde_json::{json, Value};
use std::{
    fs::OpenOptions,
    net::SocketAddr,
    os::unix::fs::OpenOptionsExt,
    path::PathBuf,
    process::ExitCode,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    signal::unix::{signal, SignalKind},
    sync::watch,
};

const USAGE: &str =
    "usage: p1-observe serve --dir D --listen 127.0.0.1:P --config C.json --events E.jsonl";
/// How long closing may take. A paused failpoint can hold a writer forever.
const SHUTDOWN_DEADLINE: Duration = Duration::from_secs(10);
const EXIT_REFUSED: u8 = 1;
const EXIT_FAILED: u8 = 2;
const EXIT_DEADLINE: i32 = 3;

struct Args {
    dir: PathBuf,
    listen: SocketAddr,
    config: PathBuf,
    events: PathBuf,
}

/// `serve` and each of the four flags exactly once; anything else is refused.
fn args() -> Result<Args, String> {
    let mut it = std::env::args_os().skip(1);
    if it.next().as_deref() != Some("serve".as_ref()) {
        return Err(USAGE.into());
    }
    let mut values: [Option<std::ffi::OsString>; 4] = [None, None, None, None];
    while let Some(flag) = it.next() {
        let slot = match flag.to_str() {
            Some("--dir") => 0,
            Some("--listen") => 1,
            Some("--config") => 2,
            Some("--events") => 3,
            _ => return Err(USAGE.into()),
        };
        if values[slot].replace(it.next().ok_or(USAGE)?).is_some() {
            return Err(USAGE.into());
        }
    }
    let [Some(dir), Some(listen), Some(config), Some(events)] = values else {
        return Err(USAGE.into());
    };
    Ok(Args {
        dir: dir.into(),
        listen: config::listen_addr(listen.to_str().ok_or(USAGE)?)?,
        config: config.into(),
        events: events.into(),
    })
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err((code, message)) => {
            eprintln!("p1-observe: {message}");
            ExitCode::from(code)
        }
    }
}

/// Write one evidence line, or end the process: a run with a hole in its
/// evidence must not look complete.
fn record(events: &Events, event: &str, t_ns: i64, fields: Value) {
    if let Err(e) = events.emit(event, t_ns, fields) {
        eprintln!("p1-observe: evidence write failed: {e}");
        std::process::exit(EXIT_FAILED.into());
    }
}

/// Wall and monotonic time taken together, so a clock step can be seen.
fn clock(origin: Instant) -> (i64, Value) {
    let wall = now_ns();
    let mono = origin.elapsed().as_nanos() as u64;
    (wall, json!({ "mono_ns": mono }))
}

fn run() -> Result<(), (u8, String)> {
    let origin = Instant::now();
    let refused = |message: String| (EXIT_REFUSED, message);

    // Everything that can be judged without touching state comes first.
    let args = args().map_err(refused)?;
    let bytes = config::read_bounded(&args.config).map_err(refused)?;
    let settings = config::parse(&bytes, Features::BUILT).map_err(refused)?;
    if let Some(dir) = settings
        .failpoint
        .as_ref()
        .and_then(|f| f.barrier_dir.as_ref())
    {
        if !dir.is_dir() {
            return Err(refused("failpoint.barrier_dir is not a directory".into()));
        }
    }

    // The same checks and instance lock as `observer-observe serve`, so the two
    // can never serve one state directory.
    Authority::open(&args.dir, false)
        .map_err(|e| refused(format!("state directory refused: {e}")))?;
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(args.dir.join("server.lock"))
        .map_err(|_| refused("cannot open server.lock".into()))?;
    lock.try_lock()
        .map_err(|_| refused("another server holds the state directory".into()))?;

    let events = Arc::new(
        Events::create(&args.events, events::MAX_EVENT_BYTES)
            .map_err(|e| refused(format!("cannot create the events file: {e}")))?,
    );
    let (wall, mut start) = clock(origin);
    start["pid"] = std::process::id().into();
    start["build"] = json!({
        "version": env!("CARGO_PKG_VERSION"),
        "debug_assertions": cfg!(debug_assertions),
        "failpoints": Features::BUILT.failpoints,
        "test_mutants": Features::BUILT.test_mutants,
    });
    start["listen"] = args.listen.to_string().into();
    start["config"] = settings.to_json();
    record(&events, "start", wall, start);

    let served = serve(&args, &settings, &events, origin);
    let (wall, mut stop) = clock(origin);
    stop["clean"] = served.is_ok().into();
    if let (Ok(Value::Object(samples)), Some(stop)) = (&served, stop.as_object_mut()) {
        stop.extend(samples.clone());
    }
    record(&events, "stop", wall, stop);
    events
        .sync()
        .map_err(|e| (EXIT_FAILED, format!("evidence sync failed: {e}")))?;
    drop(lock);
    served.map(drop).map_err(|message| (EXIT_FAILED, message))
}

/// Open the application, serve until a signal, and close everything. Returns
/// the sampler's totals.
fn serve(
    args: &Args,
    settings: &Settings,
    events: &Arc<Events>,
    origin: Instant,
) -> Result<Value, String> {
    let failpoint = |signal| {
        settings
            .failpoint
            .as_ref()
            .filter(|f| f.signal == signal)
            .map(|f| f.config())
    };
    let app = Arc::new(
        App::open_with_failpoint(
            &args.dir,
            settings.intake.clone(),
            failpoint(consumer::Signal::Logs),
            failpoint(consumer::Signal::Spans),
        )
        .map_err(|e| format!("opening the state failed: {e}"))?,
    );
    let runtime = build_runtime(&settings.intake).map_err(|e| format!("runtime failed: {e}"))?;
    let samples = runtime.block_on(run_service(args, settings, events, &app, origin))?;
    // Both wait for in-flight writer work; the watchdog bounds them.
    drop(runtime);
    drop(app);
    Ok(samples)
}

async fn run_service(
    args: &Args,
    settings: &Settings,
    events: &Arc<Events>,
    app: &Arc<App>,
    origin: Instant,
) -> Result<Value, String> {
    // Handlers go in before `LISTENING`, so a caller's signal is never lost.
    let handler = |kind| signal(kind).map_err(|e| format!("signal handler failed: {e}"));
    let mut term = handler(SignalKind::terminate())?;
    let mut int = handler(SignalKind::interrupt())?;
    let listener = TcpListener::bind(args.listen)
        .await
        .map_err(|e| format!("bind failed: {e}"))?;
    let addr = listener
        .local_addr()
        .map_err(|e| format!("bind failed: {e}"))?;

    // The first sample precedes the consumers, so intents left by an earlier
    // run are on record before anything can release them.
    let mut sampler = Sampler::new(app.clone(), events.clone());
    sampler.sample();
    let stop_sampler = Arc::new(AtomicBool::new(false));
    let interval = settings.sampler;
    let sampler = {
        let stop = stop_sampler.clone();
        thread::spawn(move || loop {
            thread::sleep(interval);
            // Read the flag first, so the last sample follows the stop.
            let last = stop.load(Ordering::SeqCst);
            sampler.sample();
            if last {
                return sampler.totals();
            }
        })
    };

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let consumers: Vec<_> = settings
        .consumers
        .iter()
        .map(|c| spawn_consumer(c, app, events, &shutdown_rx))
        .collect();

    let (wall, mut listening) = clock(origin);
    listening["addr"] = addr.to_string().into();
    record(events, "listening", wall, listening);
    println!("LISTENING {addr}");
    let mut server = tokio::spawn(ingest::serve(listener, app.clone()));

    let failed = tokio::select! {
        _ = term.recv() => None,
        _ = int.recv() => None,
        ended = &mut server => Some(match ended {
            Ok(Ok(())) => "intake stopped".to_string(),
            Ok(Err(e)) => format!("intake failed: {e}"),
            Err(e) => format!("intake task failed: {e}"),
        }),
    };
    watchdog(events.clone());
    let _ = shutdown_tx.send(true);
    server.abort();
    if let Some(reason) = &failed {
        record(events, "intake_exit", now_ns(), json!({ "reason": reason }));
    }
    for consumer in consumers {
        if consumer.await.is_err() {
            return Err("a consumer watcher failed".into());
        }
    }
    stop_sampler.store(true, Ordering::SeqCst);
    let samples = sampler.join().map_err(|_| "the attempt sampler failed")?;
    match failed {
        Some(reason) => Err(reason),
        None => Ok(samples),
    }
}

/// Run one consumer and record its exit when it happens, parked or not.
fn spawn_consumer(
    consumer: &Consumer,
    app: &Arc<App>,
    events: &Arc<Events>,
    shutdown: &watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let signal = consumer.signal;
    let log = match signal {
        consumer::Signal::Logs => app.logs(),
        consumer::Signal::Spans => app.spans(),
    };
    let task = tokio::spawn(consumer::run(
        signal,
        log.clone(),
        app.authority().clone(),
        consumer.url.clone(),
        consumer.cfg.clone(),
        shutdown.clone(),
    ));
    let (events, shutdown) = (events.clone(), shutdown.clone());
    tokio::spawn(async move {
        let result = task.await;
        let mut exit = json!({
            "signal": signal_name(signal),
            // True when it returned without being asked to.
            "early": !*shutdown.borrow(),
            "panicked": result.is_err(),
        });
        if let Ok(stats) = result {
            exit["stats"] = stats_json(stats);
        }
        record(&events, "consumer_exit", now_ns(), exit);
    })
}

fn stats_json(stats: ConsumerStats) -> Value {
    // Exhaustive, so a new library counter cannot go unrecorded.
    let ConsumerStats {
        dispatched,
        retired,
        partial,
        permanent,
        retryable,
        ambiguous,
        held_skipped,
        revoked_held,
        quarantined,
        corrupt,
        authority_errors,
        log_errors,
        faulted,
        settle_retries,
        mark_retries,
        orphan_peak,
        outstanding_peak,
        tenant_orphan_peak,
        in_flight_peak,
        overflow_peak,
    } = stats;
    json!({
        "dispatched": dispatched,
        "retired": retired,
        "partial": partial,
        "permanent": permanent,
        "retryable": retryable,
        "ambiguous": ambiguous,
        "held_skipped": held_skipped,
        "revoked_held": revoked_held,
        "quarantined": quarantined,
        "corrupt": corrupt,
        "authority_errors": authority_errors,
        "log_errors": log_errors,
        "faulted": faulted,
        "settle_retries": settle_retries,
        "mark_retries": mark_retries,
        "orphan_peak": orphan_peak,
        "outstanding_peak": outstanding_peak,
        "tenant_orphan_peak": tenant_orphan_peak,
        "in_flight_peak": in_flight_peak,
        "overflow_peak": overflow_peak,
    })
}

/// End the process if closing does not finish. Normal exit beats this thread.
fn watchdog(events: Arc<Events>) {
    thread::spawn(move || {
        thread::sleep(SHUTDOWN_DEADLINE);
        eprintln!("p1-observe: shutdown deadline passed; exiting");
        let limit = json!({ "limit_ms": SHUTDOWN_DEADLINE.as_millis() as u64 });
        record(&events, "shutdown_deadline", now_ns(), limit);
        std::process::exit(EXIT_DEADLINE);
    });
}

/// Records the durable attempt set of both signals whenever it changes. Runs on
/// its own thread with short read-only reads, so a busy runtime cannot starve it.
struct Sampler {
    app: Arc<App>,
    events: Arc<Events>,
    last: Option<[Vec<String>; 2]>,
    /// Which signal's read is failing, so an outage is one line, not thousands.
    failing: [bool; 2],
    samples: u64,
    errors: u64,
    previous_start: Option<i64>,
    max_gap_ns: i64,
}

impl Sampler {
    fn new(app: Arc<App>, events: Arc<Events>) -> Self {
        Self {
            app,
            events,
            last: None,
            failing: [false; 2],
            samples: 0,
            errors: 0,
            previous_start: None,
            max_gap_ns: 0,
        }
    }

    fn sample(&mut self) {
        let start = now_ns();
        let mut sets: [Vec<String>; 2] = Default::default();
        let mut complete = true;
        for (index, (name, log)) in [("logs", self.app.logs()), ("traces", self.app.spans())]
            .into_iter()
            .enumerate()
        {
            match log.attempts() {
                Ok(attempts) => {
                    sets[index] = attempts
                        .iter()
                        .map(|a| consumer::attempt_wire(a.attempt))
                        .collect();
                    sets[index].sort();
                    self.failing[index] = false;
                }
                Err(e) => {
                    complete = false;
                    self.errors += 1;
                    if !std::mem::replace(&mut self.failing[index], true) {
                        let fields = json!({ "signal": name, "kind": format!("{:?}", e.kind) });
                        record(&self.events, "sampler_error", now_ns(), fields);
                    }
                }
            }
        }
        // A partial read is no evidence that anything left the set.
        if !complete {
            return;
        }
        self.samples += 1;
        if let Some(previous) = self.previous_start {
            self.max_gap_ns = self.max_gap_ns.max(start - previous);
        }
        if self.last.as_ref() != Some(&sets) {
            let all: Vec<&String> = sets.iter().flatten().collect();
            let fields = json!({
                // A departure happened after the previous read began and before
                // this line's `t_ns`.
                "after_ns": self.previous_start,
                "attempts": all,
                "by_signal": { "logs": sets[0], "traces": sets[1] },
            });
            record(&self.events, "attempts", now_ns(), fields);
            self.last = Some(sets);
        }
        self.previous_start = Some(start);
    }

    fn totals(&self) -> Value {
        json!({
            "samples": self.samples,
            "sample_errors": self.errors,
            "sample_max_gap_ns": self.max_gap_ns,
        })
    }
}
