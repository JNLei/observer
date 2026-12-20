//! Signal isolation: a stalled writer on one signal must never block the other
//! signal, including under bounded concurrency. Blocking authorization and
//! append run off the async workers, and the per-signal commit capacity is
//! independent.

mod common;

use common::*;
use observer_observe::Config;
use std::time::{Duration, Instant};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_spans_do_not_block_logs() {
    let dir = TempDir::new();
    let p = provision(&dir.0, observer_observe::authority::Capture::Full);
    let cfg = Config {
        commit_concurrency: 2,
        ..Default::default()
    };
    let (port, app) = spawn(&dir.0, cfg).await;

    // Stall the spans writer by holding its exclusive revoke barrier.
    let barrier = app.spans().revoke_barrier();

    // Two span requests reach the (stalled) span commit stage, off the async
    // workers, and hold both span commit permits.
    let span_body = traces_request(vec![make_span(1)], vec![]);
    let sb1 = span_body.clone();
    let tok = p.token.clone();
    let t1 = std::thread::spawn(move || post_spans(port, &tok, sb1));
    let sb2 = span_body.clone();
    let tok = p.token.clone();
    let t2 = std::thread::spawn(move || post_spans(port, &tok, sb2));

    // Give them time to reach the stalled commit stage (authorize + decode are
    // ~ms; this is ample).
    std::thread::sleep(Duration::from_millis(500));

    // A logs request must still succeed promptly: its commit capacity is
    // independent and nothing blocks the async workers.
    let start = Instant::now();
    let r = post_logs(port, &p.token, logs_request(vec![make_log(1)], vec![]));
    let elapsed = start.elapsed();
    assert_eq!(
        r.status,
        200,
        "logs blocked by stalled spans: status={} body={:?}",
        r.status,
        String::from_utf8_lossy(&r.body)
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "logs append took {elapsed:?}"
    );

    // Both span commit permits are held: a third span request is refused 503
    // (bounded per-signal concurrency).
    let r3 = post_spans(port, &p.token, span_body.clone());
    assert_eq!(r3.status, 503, "span commit capacity was not bounded");

    // Release the spans writer; both stalled requests complete.
    drop(barrier);
    assert_eq!(t1.join().unwrap().status, 200);
    assert_eq!(t2.join().unwrap().status, 200);
}
