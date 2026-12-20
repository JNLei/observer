//! Grant identity: interleaved, asymmetric tenant/credential ids must map
//! correctly through both signals, with durable identity, policy version,
//! per-tenant quota, and scoped hold after revoke and restart. This is the
//! regression that catches the swapped tenant/credential grant columns.

mod common;

use common::*;
use observer_ingest_log::{Batch, BatchState, IngestLog};
use observer_observe::authority::{
    Action, Authority, Capture, CredentialConfig, Key, TenantConfig,
};
use observer_observe::Config;
use std::path::Path;

struct Cred {
    token: String,
    id: String,
    tenant: u64,
    credential: u64,
}

struct Interleaved {
    owner: String,
    bravo: Cred,
    alpha: Cred,
    alpha2: Cred,
}

/// Create tenants alpha (id 1) and bravo (id 2), then issue bravo's credential
/// first so credential ids interleave with tenant ids: bravo cred#1 -> tenant 2,
/// alpha cred#2 -> tenant 1, alpha2 cred#3 -> tenant 1.
fn provision_interleaved(dir: &Path) -> Interleaved {
    let auth = Authority::open(dir, true).unwrap();
    auth.provision(dir, false).unwrap();
    let ticket = std::fs::read_to_string(dir.join("bootstrap.token"))
        .unwrap()
        .trim()
        .to_string();
    let owner = auth.bootstrap(&Key::from_token(&ticket).unwrap()).unwrap();
    let owner_key = Key::from_token(&owner.token).unwrap();

    auth.create_tenant(
        &owner_key,
        TenantConfig {
            tenant: "alpha".into(),
            capture: Capture::Full,
        },
    )
    .unwrap();
    auth.create_tenant(
        &owner_key,
        TenantConfig {
            tenant: "bravo".into(),
            capture: Capture::Full,
        },
    )
    .unwrap();
    let bravo_cred = auth
        .issue(
            &owner_key,
            "bravo",
            CredentialConfig {
                service: "b".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    let alpha_cred = auth
        .issue(
            &owner_key,
            "alpha",
            CredentialConfig {
                service: "a".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();
    let alpha2_cred = auth
        .issue(
            &owner_key,
            "alpha",
            CredentialConfig {
                service: "a2".into(),
                permissions: vec![Action::IngestLogs, Action::IngestSpans],
            },
        )
        .unwrap();

    let (bravo_t, bravo_c) = auth.resolve("bravo", &bravo_cred.id).unwrap();
    let (alpha_t, alpha_c) = auth.resolve("alpha", &alpha_cred.id).unwrap();
    let (alpha2_t, alpha2_c) = auth.resolve("alpha", &alpha2_cred.id).unwrap();

    // The asymmetry the original bug hid: credential ids differ from tenant ids.
    assert_ne!(bravo_t, bravo_c);
    assert_ne!(alpha_t, alpha_c);
    assert_eq!(alpha_t, alpha2_t);
    assert_ne!(alpha_c, alpha2_c);

    Interleaved {
        owner: owner.token,
        bravo: Cred {
            token: bravo_cred.token,
            id: bravo_cred.id,
            tenant: bravo_t,
            credential: bravo_c,
        },
        alpha: Cred {
            token: alpha_cred.token,
            id: alpha_cred.id,
            tenant: alpha_t,
            credential: alpha_c,
        },
        alpha2: Cred {
            token: alpha2_cred.token,
            id: alpha2_cred.id,
            tenant: alpha2_t,
            credential: alpha2_c,
        },
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interleaved_ids_are_attributed_to_the_right_tenant_and_credential() {
    let dir = TempDir::new();
    let p = provision_interleaved(&dir.0);
    let (port, app) = spawn(&dir.0, Config::default()).await;

    assert_eq!(
        post_logs(
            port,
            &p.bravo.token,
            logs_request(vec![make_log(1)], vec![])
        )
        .status,
        200
    );
    assert_eq!(
        post_logs(
            port,
            &p.alpha.token,
            logs_request(vec![make_log(2)], vec![])
        )
        .status,
        200
    );
    assert_eq!(
        post_logs(
            port,
            &p.alpha2.token,
            logs_request(vec![make_log(3)], vec![])
        )
        .status,
        200
    );
    assert_eq!(
        post_spans(
            port,
            &p.alpha.token,
            traces_request(vec![make_span(1)], vec![])
        )
        .status,
        200
    );

    // Logs in commit order: bravo, alpha, alpha2 — each attributed correctly.
    let log_batches = read_batches(app.logs().as_ref());
    assert_eq!(log_batches.len(), 3);
    assert_eq!(log_batches[0].0.tenant, p.bravo.tenant);
    assert_eq!(log_batches[0].0.credential, p.bravo.credential);
    assert_eq!(log_batches[1].0.tenant, p.alpha.tenant);
    assert_eq!(log_batches[1].0.credential, p.alpha.credential);
    assert_eq!(log_batches[2].0.tenant, p.alpha2.tenant);
    assert_eq!(log_batches[2].0.credential, p.alpha2.credential);
    // Policy version rides along with every committed batch.
    for b in &log_batches {
        assert!(b.0.policy_version > 0);
    }
    // Quota lands on the owning tenant: bravo 1 batch, alpha 2 batches.
    assert_eq!(app.logs().tenant_stats(p.bravo.tenant).unwrap().batches, 1);
    assert_eq!(app.logs().tenant_stats(p.alpha.tenant).unwrap().batches, 2);

    // Spans: alpha only.
    let span_batches = read_batches(app.spans().as_ref());
    assert_eq!(span_batches.len(), 1);
    assert_eq!(span_batches[0].0.tenant, p.alpha.tenant);
    assert_eq!(span_batches[0].0.credential, p.alpha.credential);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoke_holds_only_that_credential_across_both_signals() {
    let dir = TempDir::new();
    let p = provision_interleaved(&dir.0);
    let (port, app) = spawn(&dir.0, Config::default()).await;

    assert_eq!(
        post_logs(
            port,
            &p.alpha.token,
            logs_request(vec![make_log(1)], vec![])
        )
        .status,
        200
    );
    assert_eq!(
        post_logs(
            port,
            &p.alpha2.token,
            logs_request(vec![make_log(2)], vec![])
        )
        .status,
        200
    );
    assert_eq!(
        post_logs(
            port,
            &p.bravo.token,
            logs_request(vec![make_log(3)], vec![])
        )
        .status,
        200
    );
    assert_eq!(
        post_spans(
            port,
            &p.alpha2.token,
            traces_request(vec![make_span(1)], vec![])
        )
        .status,
        200
    );

    let owner_key = Key::from_token(&p.owner).unwrap();
    let held = app
        .revoke_and_hold(&owner_key, "alpha", &p.alpha2.id)
        .unwrap();
    assert!(held >= 2, "expected >= 2 held batches, got {held}");

    // alpha2's batches are held; alpha's and bravo's stay pending.
    for (stored, _) in read_batches(app.logs().as_ref()) {
        if stored.credential == p.alpha2.credential {
            assert_eq!(stored.state, BatchState::Held);
        } else {
            assert_eq!(stored.state, BatchState::Pending);
        }
    }
    for (stored, _) in read_batches(app.spans().as_ref()) {
        assert_eq!(stored.credential, p.alpha2.credential);
        assert_eq!(stored.state, BatchState::Held);
    }

    // alpha2 refused; alpha and bravo still work.
    assert_eq!(
        post_logs(
            port,
            &p.alpha2.token,
            logs_request(vec![make_log(9)], vec![])
        )
        .status,
        401
    );
    assert_eq!(
        post_logs(
            port,
            &p.alpha.token,
            logs_request(vec![make_log(10)], vec![])
        )
        .status,
        200
    );
}

#[test]
fn reopen_reconciles_holds_after_revoke_without_hold() {
    let dir = TempDir::new();
    let p = provision(&dir.0, Capture::Full);
    let app = observer_observe::ingest::App::open(&dir.0, Config::default()).unwrap();
    let (tenant_id, credential_id) = app
        .authority()
        .resolve(&p.tenant, &p.credential_id)
        .unwrap();

    let batch = Batch {
        tenant: tenant_id,
        credential: credential_id,
        policy_version: 1,
        n: 1,
        payload: vec![1, 2, 3, 4],
    };
    app.logs().append(batch.clone()).unwrap();
    app.spans().append(batch).unwrap();

    // Revoke WITHOUT holding (simulates a crash between revoke and hold).
    let owner_key = Key::from_token(&p.owner_token).unwrap();
    app.authority()
        .revoke(&owner_key, &p.tenant, &p.credential_id)
        .unwrap();

    // Still pending on both signals: the hold never ran.
    assert_eq!(
        app.logs().read(1, usize::MAX).unwrap()[0].state,
        BatchState::Pending
    );
    assert_eq!(
        app.spans().read(1, usize::MAX).unwrap()[0].state,
        BatchState::Pending
    );

    // "Crash" and reopen: reconcile_holds must hold the committed batches on
    // both signals.
    drop(app);
    let app = observer_observe::ingest::App::open(&dir.0, Config::default()).unwrap();
    let logs = app.logs().read(1, usize::MAX).unwrap();
    let spans = app.spans().read(1, usize::MAX).unwrap();
    assert_eq!(logs.len(), 1);
    assert_eq!(spans.len(), 1);
    for page in [&logs[0], &spans[0]] {
        assert_eq!(page.state, BatchState::Held);
        assert_eq!(page.tenant, tenant_id);
        assert_eq!(page.credential, credential_id);
    }
}
