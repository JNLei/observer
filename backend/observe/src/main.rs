//! Headless local OTLP/HTTP intake service (P1 I3a).
//!
//! The operator's Unix account is the installation trust root: `init` creates
//! the authority and publishes a private bootstrap token that lasts 15 minutes,
//! `serve` runs the intake loop, `recover-owner` re-publishes a fresh bootstrap token
//! for local owner recovery, `invalidate-log-readers` ends the credentials for log
//! metadata in a restored authority before it is served, and each `allow-…` command
//! gives the owner one more kind of right in one tenant (see [`opt_in`]). Bind is
//! loopback-only.

use std::{
    env,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
};

use observer_observe::{
    authority::{lock_server, Authority},
    build_runtime,
    capture::RedactionConfig,
    consumer, ingest, Config, Error, Result, VisibilityContract,
};
use tokio::net::TcpListener;
use tokio::sync::watch;

fn main() {
    if let Err(e) = run() {
        eprintln!(
            "observe: {e:?} (usage: observe init|serve|recover-owner|\
             invalidate-log-readers ABSOLUTE_STATE_DIR, \
             or observe allow-grant-changes|allow-agent-tasks|allow-agent-discovery|\
             allow-agent-disable|allow-service-account-disable|allow-member-management|\
             allow-log-metadata-reads ABSOLUTE_STATE_DIR TENANT_ID)"
        );
        std::process::exit(1);
    }
}

type OptIn = fn(&Authority, &Path, &str) -> Result<bool>;

/// The operator command `op` that gives the owner rights in one tenant, if it is one.
fn opt_in(op: &str) -> Option<OptIn> {
    Some(match op {
        // See and change service accounts' grants.
        "allow-grant-changes" => Authority::allow_grant_changes,
        // Create agents and delegate status reads to them.
        "allow-agent-tasks" => Authority::allow_agent_tasks,
        "allow-agent-discovery" => Authority::allow_agent_discovery,
        "allow-agent-disable" => Authority::allow_agent_disable,
        "allow-service-account-disable" => Authority::allow_service_account_disable,
        // Also lets the owner act as any member: it receives their tokens.
        "allow-member-management" => Authority::allow_member_management,
        // Also lets the owner read as any such service account: it receives their tokens.
        "allow-log-metadata-reads" => Authority::allow_log_metadata_reads,
        _ => return None,
    })
}

fn run() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let op = args
        .next()
        .and_then(|v| v.into_string().ok())
        .ok_or(Error::Invalid)?;
    let dir = PathBuf::from(args.next().ok_or(Error::Invalid)?);
    if let Some(allow) = opt_in(&op) {
        let tenant = args.next().and_then(|v| v.into_string().ok());
        let (Some(tenant), None) = (tenant, args.next()) else {
            return Err(Error::Invalid);
        };
        let added = allow(&Authority::open(&dir, false)?, &dir, &tenant)?;
        println!("{}", if added { "ALLOWED" } else { "ALREADY ALLOWED" });
        return Ok(());
    }
    let known = matches!(
        op.as_str(),
        "init" | "recover-owner" | "serve" | "invalidate-log-readers"
    );
    if args.next().is_some() || !known {
        return Err(Error::Invalid);
    }
    if op == "invalidate-log-readers" {
        let ended = Authority::open(&dir, false)
            .and_then(|auth| auth.invalidate_restored_log_readers(&dir))
            .inspect_err(|_| {
                eprintln!(
                    "observe: WARNING: invalidate-log-readers failed. Restored credentials for \
                     log metadata may still work, and serve may still start. Do not start the \
                     server, and stop it if it is running. Fix the cause and repeat this \
                     command until it succeeds."
                );
            })?;
        println!("INVALIDATED {ended}");
        return Ok(());
    }
    let auth = Authority::open(&dir, op == "init")?;
    if op != "serve" {
        return auth.provision(&dir, op == "recover-owner");
    }
    // Single-server instance lock: the ingest logs also take an exclusive
    // process lock per signal, but a second server must be refused early.
    let _lock = lock_server(&dir)?;

    let addr: SocketAddr = env::var("OBSERVE_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:4318".into())
        .parse()
        .map_err(|_| Error::Invalid)?;
    if !addr.ip().is_loopback() {
        return Err(Error::Invalid);
    }

    // Benchmark-only opt-ins (loopback, synthetic fixtures). Absent -> the
    // production defaults. `OBSERVE_SYNTHETIC_SPANS` accepts seed-derived
    // span timestamps outside the realtime window; `OBSERVE_NO_REDACT` clears
    // the blocked-substring list so the P1 fidelity run keeps typed content.
    let mut cfg = Config::default();
    if env::var_os("OBSERVE_SYNTHETIC_SPANS").is_some() {
        cfg.span_window_ns = None;
    }
    if env::var_os("OBSERVE_NO_REDACT").is_some() {
        cfg.redaction = RedactionConfig {
            blocked_substrings: Vec::new(),
        };
    }
    // Opt-in I3b sink consumers: one per signal, bounded, independent, with
    // graceful shutdown. Absent -> intake-only (I3a behaviour preserved). A
    // visibility declaration is only honoured for a *configured* consumer and
    // is never implied by a bare URL (B1).
    let sink_logs = env::var("OBSERVE_SINK_LOGS").ok();
    let sink_spans = env::var("OBSERVE_SINK_SPANS").ok();
    if sink_logs.is_some() {
        cfg.logs_sink_visibility = sink_visibility("OBSERVE_SINK_LOGS_VISIBILITY")?;
    }
    if sink_spans.is_some() {
        cfg.spans_sink_visibility = sink_visibility("OBSERVE_SINK_SPANS_VISIBILITY")?;
    }
    // Opt-in draft reads of log metadata from a private backend (#86). Absent -> no routes.
    cfg.log_read_socket = env::var_os("OBSERVE_LOG_READ_SOCKET").map(PathBuf::from);
    let app = Arc::new(ingest::App::open(&dir, cfg.clone())?);
    let runtime = build_runtime(&cfg)?;

    let consumer_cfg = consumer::ConsumerConfig {
        stamp_identity: env::var_os("OBSERVE_STAMP_IDENTITY").is_some(),
        ..consumer::ConsumerConfig::default()
    };

    runtime.block_on(async {
        let listener = TcpListener::bind(addr).await?;
        println!("LISTENING {}", listener.local_addr()?);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let mut consumers = Vec::new();
        if let Some(url) = sink_logs {
            require_loopback_url(&url)?;
            consumers.push((
                "logs",
                tokio::spawn(consumer::run(
                    consumer::Signal::Logs,
                    app.logs().clone(),
                    app.authority().clone(),
                    url,
                    consumer_cfg.clone(),
                    shutdown_rx.clone(),
                )),
            ));
        }
        if let Some(url) = sink_spans {
            require_loopback_url(&url)?;
            consumers.push((
                "spans",
                tokio::spawn(consumer::run(
                    consumer::Signal::Spans,
                    app.spans().clone(),
                    app.authority().clone(),
                    url,
                    consumer_cfg.clone(),
                    shutdown_rx.clone(),
                )),
            ));
        }
        let server = tokio::spawn(async move {
            let _ = ingest::serve(listener, app).await;
        });
        wait_for_shutdown().await;
        let _ = shutdown_tx.send(true);
        // Stop accepting at once so SIGTERM terminates the process; consumers
        // finish at most one in-flight dispatch (bounded by request_timeout)
        // and any outstanding batches stay durably committed in the log.
        server.abort();
        for (name, c) in consumers {
            match c.await {
                Ok(stats) => eprintln!("observe consumer {name}: {stats:?}"),
                Err(e) => eprintln!("observe consumer {name}: task failed: {e}"),
            }
        }
        Ok(())
    })
}

/// Parse an explicit synchronous-visibility declaration. The only recognized
/// value is `sync` (`AdapterDeclaredSyncVisible`); any other non-empty value is
/// refused at startup (fail closed). Absent -> `Unknown`: a bare URL never
/// implies visibility.
fn sink_visibility(var: &str) -> Result<VisibilityContract> {
    match env::var(var) {
        Ok(v) if v == "sync" => Ok(VisibilityContract::AdapterDeclaredSyncVisible),
        Ok(_) => Err(Error::Invalid),
        Err(_) => Ok(VisibilityContract::Unknown),
    }
}

/// A sink URL must be a loopback HTTP destination; anything else is refused at
/// startup rather than failing per dispatch.
fn require_loopback_url(url: &str) -> Result<()> {
    match url.parse::<hyper::Uri>() {
        Ok(uri)
            if matches!(uri.host(), Some("127.0.0.1") | Some("localhost"))
                && matches!(uri.scheme_str(), Some("http")) =>
        {
            Ok(())
        }
        _ => Err(Error::Invalid),
    }
}

/// Block until SIGTERM or SIGINT, then return (triggering graceful stop).
async fn wait_for_shutdown() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}
