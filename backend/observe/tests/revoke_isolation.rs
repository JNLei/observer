//! F1 regression: revoking a credential while one writer is stalled must not
//! block the other signal, and pending revoke work is bounded. Runs on the
//! production runtime shape (`build_runtime`) with default config.

mod common;

use common::*;
use observer_ingest_log::BatchState;
use observer_observe::authority::{Action, Authority, Capture, CredentialConfig, Key};
use observer_observe::Config;
use std::time::{Duration, Instant};

fn run_revoke_isolation(stall_spans: bool) {
    let cfg = Config::default();
    let runtime = observer_observe::build_runtime(&cfg).unwrap();
    runtime.block_on(async move {
        let dir = TempDir::new();
        let p = provision(&dir.0, Capture::Full);

        // A second credential in the same tenant, unrelated to the probe.
        let auth = Authority::open(&dir.0, false).unwrap();
        let owner_key = Key::from_token(&p.owner_token).unwrap();
        let cred2 = auth
            .issue(
                &owner_key,
                &p.tenant,
                CredentialConfig {
                    service: "victim".into(),
                    permissions: vec![Action::IngestLogs, Action::IngestSpans],
                },
            )
            .unwrap();
        drop(auth);

        let (port, app) = spawn(&dir.0, cfg).await;

        // Seed: cred2 commits to both signals; the probe credential commits too.
        assert_eq!(
            post_logs(port, &cred2.token, logs_request(vec![make_log(1)], vec![])).status,
            200
        );
        assert_eq!(
            post_spans(
                port,
                &cred2.token,
                traces_request(vec![make_span(1)], vec![])
            )
            .status,
            200
        );
        assert_eq!(
            post_logs(port, &p.token, logs_request(vec![make_log(2)], vec![])).status,
            200
        );

        // Stall the chosen signal's writer.
        let barrier = if stall_spans {
            app.spans().revoke_barrier()
        } else {
            app.logs().revoke_barrier()
        };

        // Revoke cred2 (unrelated to the probe) in the background. It blocks on
        // the stalled signal's barrier after its durable revoke.
        let revoke_path = format!("/api/v1/tenants/{}/credentials/{}", p.tenant, cred2.id);
        let port2 = port;
        let owner2 = p.owner_token.clone();
        let revoke_thread = std::thread::spawn(move || delete_json(port2, &revoke_path, &owner2));

        // Let the revoke reach the stalled barrier (its durable revoke and the
        // other signal's barrier are ~ms).
        std::thread::sleep(Duration::from_millis(500));

        // The unaffected signal must still commit durably.
        let start = Instant::now();
        let probe = if stall_spans {
            post_logs(port, &p.token, logs_request(vec![make_log(3)], vec![]))
        } else {
            post_spans(port, &p.token, traces_request(vec![make_span(2)], vec![]))
        };
        let elapsed = start.elapsed();
        assert_eq!(
            probe.status,
            200,
            "unaffected signal blocked by revoke: {}",
            String::from_utf8_lossy(&probe.body)
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "unaffected signal took {elapsed:?}"
        );

        // Retries stay bounded: a second concurrent revoke is refused 503, not
        // queued to pin the blocking pool.
        let retry = delete_json(
            port,
            &format!("/api/v1/tenants/{}/credentials/{}", p.tenant, cred2.id),
            &p.owner_token,
        );
        assert_eq!(retry.status, 503, "revoke retry was not bounded");

        // Release the stall: the revoke completes, the credential stays revoked,
        // and its committed batches are held on both signals.
        drop(barrier);
        let revoke_result = revoke_thread.join().unwrap();
        assert_eq!(
            revoke_result.status,
            204,
            "revoke did not complete: {}",
            String::from_utf8_lossy(&revoke_result.body)
        );

        assert_eq!(
            post_logs(port, &cred2.token, logs_request(vec![make_log(9)], vec![])).status,
            401
        );

        let (_, credential_id) = app.authority().resolve(&p.tenant, &cred2.id).unwrap();
        let logs_held = read_batches(app.logs().as_ref())
            .iter()
            .any(|(s, _)| s.credential == credential_id && s.state == BatchState::Held);
        let spans_held = read_batches(app.spans().as_ref())
            .iter()
            .any(|(s, _)| s.credential == credential_id && s.state == BatchState::Held);
        assert!(logs_held, "cred2 logs batches were not held");
        assert!(spans_held, "cred2 spans batches were not held");
    });
}

#[test]
fn revoke_while_spans_stalled_does_not_block_logs() {
    run_revoke_isolation(true);
}

#[test]
fn revoke_while_logs_stalled_does_not_block_spans() {
    run_revoke_isolation(false);
}
