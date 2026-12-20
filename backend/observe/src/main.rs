//! Headless local OTLP/HTTP intake service (P1 I3a).
//!
//! The operator's Unix account is the installation trust root: `init` creates
//! the authority and publishes a private bootstrap token, `serve` runs the
//! intake loop, and `recover-owner` re-publishes a fresh bootstrap token for
//! local owner recovery. Bind is loopback-only.

use std::{
    env, fs::OpenOptions, net::SocketAddr, os::unix::fs::OpenOptionsExt, path::PathBuf, sync::Arc,
};

use observer_observe::{authority::Authority, ingest, Config, Error, Result};
use tokio::net::TcpListener;

fn main() {
    if let Err(e) = run() {
        eprintln!("observe: {e:?} (usage: observe init|serve|recover-owner ABSOLUTE_STATE_DIR)");
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let mut args = env::args_os().skip(1);
    let op = args
        .next()
        .and_then(|v| v.into_string().ok())
        .ok_or(Error::Invalid)?;
    let dir = PathBuf::from(args.next().ok_or(Error::Invalid)?);
    if args.next().is_some() || !matches!(op.as_str(), "init" | "recover-owner" | "serve") {
        return Err(Error::Invalid);
    }
    let auth = Authority::open(&dir, op == "init")?;
    if op != "serve" {
        return auth.provision(&dir, op == "recover-owner");
    }
    // Single-server instance lock: the ingest logs also take an exclusive
    // process lock per signal, but a second server must be refused early.
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(dir.join("server.lock"))?;
    lock.try_lock().map_err(|_| Error::Internal)?;

    let addr: SocketAddr = env::var("OBSERVE_LISTEN")
        .unwrap_or_else(|_| "127.0.0.1:4318".into())
        .parse()
        .map_err(|_| Error::Invalid)?;
    if !addr.ip().is_loopback() {
        return Err(Error::Invalid);
    }

    let app = Arc::new(ingest::App::open(&dir, Config::default())?);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(4)
        .enable_all()
        .build()
        .map_err(|_| Error::Internal)?;
    runtime.block_on(async {
        let listener = TcpListener::bind(addr).await?;
        println!("LISTENING {}", listener.local_addr()?);
        ingest::serve(listener, app).await
    })
}
