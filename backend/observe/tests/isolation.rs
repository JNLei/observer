//! Signal isolation under the production runtime shape: a stalled writer on one
//! signal must never block the other signal, with the default config and the
//! binary's blocking-pool sizing (`build_runtime`). Blocking work runs off the
//! async workers, and per-signal commit capacity is bounded independently.

mod common;

use common::*;
use observer_observe::authority::Capture;
use observer_observe::Config;
use std::time::{Duration, Instant};

/// Run the isolation scenario on the production-shaped runtime. `stall_spans`
/// selects which writer is stalled; the other signal is the probe.
fn run_production(dir: &TempDir, stall_spans: bool) {
    let cfg = Config::default();
    let runtime = observer_observe::build_runtime(&cfg).unwrap();
    runtime.block_on(async move {
        let p = provision(&dir.0, Capture::Full);
        let (port, app) = spawn(&dir.0, cfg).await;

        // Stall the chosen signal's writer.
        let barrier = if stall_spans {
            app.spans().revoke_barrier()
        } else {
            app.logs().revoke_barrier()
        };

        // Fill the stalled signal's commit capacity (default 8) — more than
        // the old 4-thread blocking pool.
        let body = if stall_spans {
            traces_request(vec![make_span(1)], vec![])
        } else {
            logs_request(vec![make_log(1)], vec![])
        };
        let handles: Vec<_> = (0..8)
            .map(|i| {
                let tok = p.token.clone();
                let b = body.clone();
                let handle = std::thread::spawn(move || {
                    if stall_spans {
                        post_spans(port, &tok, b)
                    } else {
                        post_logs(port, &tok, b)
                    }
                });
                // Deterministic synchronization: wait for this request to reach
                // the commit stage (its permit is held) before sending the
                // next, so the eight requests pass the smaller decode bound
                // (`max_decoders` = 4) one at a time. Sending all eight at once
                // and sleeping a fixed interval lets them burst the decoder and
                // get refused 503 before they ever hold a commit permit, so the
                // commit capacity never fills (CI flake).
                let target = 8 - (i as usize + 1);
                let deadline = Instant::now() + Duration::from_secs(10);
                while app.commit_permits_available(stall_spans) > target {
                    assert!(
                        Instant::now() < deadline,
                        "request {i} never reached the commit stage"
                    );
                    std::thread::sleep(Duration::from_millis(5));
                }
                handle
            })
            .collect();

        // The stalled signal's commit capacity is now full: one more request on
        // that signal is refused 503 (bounded per-signal concurrency), which
        // also proves the permits are actually held.
        let overflow = if stall_spans {
            post_spans(port, &p.token, body.clone())
        } else {
            post_logs(port, &p.token, body.clone())
        };
        assert_eq!(overflow.status, 503, "stalled signal capacity not bounded");

        // The other signal must get durable 200 before release.
        let start = Instant::now();
        let probe = if stall_spans {
            post_logs(port, &p.token, logs_request(vec![make_log(2)], vec![]))
        } else {
            post_spans(port, &p.token, traces_request(vec![make_span(2)], vec![]))
        };
        let elapsed = start.elapsed();
        assert_eq!(
            probe.status,
            200,
            "other signal blocked by stalled writer: {}",
            String::from_utf8_lossy(&probe.body)
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "other signal took {elapsed:?}"
        );

        // Release: the stalled requests all commit durably and clean up.
        drop(barrier);
        for h in handles {
            assert_eq!(h.join().unwrap().status, 200);
        }

        if stall_spans {
            assert_eq!(read_batches(app.spans().as_ref()).len(), 8);
            assert_eq!(read_batches(app.logs().as_ref()).len(), 1);
        } else {
            assert_eq!(read_batches(app.logs().as_ref()).len(), 8);
            assert_eq!(read_batches(app.spans().as_ref()).len(), 1);
        }
    });
}

#[test]
fn stalled_spans_do_not_block_logs() {
    let dir = TempDir::new();
    run_production(&dir, true);
}

#[test]
fn stalled_logs_do_not_block_spans() {
    let dir = TempDir::new();
    run_production(&dir, false);
}
