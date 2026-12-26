//! Authority management API (bootstrap, tenants, credentials, revocation).
//!
//! Port of the v0.3 management endpoints only; the Evidence/query/delivery API
//! is out of scope for I3a. All writes go through `spawn_blocking` because they
//! hit the synchronous-FULL authority database.

use crate::{
    authority::{CredentialConfig, TenantConfig},
    ingest::{self, json_reply, reply, App, JSON},
    Error, Result,
};
use bytes::Bytes;
use http_body_util::Full;
use hyper::{body::Incoming, Method, Request, Response};
use observer_ingest_log::IngestLog;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

type Reply = Response<Full<Bytes>>;

pub(crate) async fn api(app: Arc<App>, req: Request<Incoming>, _started: Instant) -> Result<Reply> {
    let path = req.uri().path().to_owned();
    let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
    let key = crate::Key::from_headers(req.headers())?;
    match (req.method(), parts.as_slice()) {
        (&Method::POST, ["api", "v1", "bootstrap"]) => {
            ingest::body(req, 0, Duration::from_secs(2)).await?;
            let authority = app.authority().clone();
            let owner = tokio::task::spawn_blocking(move || authority.bootstrap(&key))
                .await
                .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!(owner)))
        }
        (&Method::POST, ["api", "v1", "tenants"]) => {
            let spec: TenantConfig = ingest::json_body(req).await?;
            let authority = app.authority().clone();
            let id = tokio::task::spawn_blocking(move || {
                authority.owner(&key)?;
                authority.create_tenant(&key, spec)
            })
            .await
            .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!({"outcome": "created", "id": id})))
        }
        (&Method::POST, ["api", "v1", "tenants", tenant, "credentials"]) => {
            let spec: CredentialConfig = ingest::json_body(req).await?;
            let tenant = (*tenant).to_string();
            let authority = app.authority().clone();
            let credential =
                tokio::task::spawn_blocking(move || authority.issue(&key, &tenant, spec))
                    .await
                    .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!(credential)))
        }
        (&Method::DELETE, ["api", "v1", "tenants", tenant, "credentials", id]) => {
            ingest::body(req, 0, Duration::from_secs(2)).await?;
            let tenant = (*tenant).to_string();
            let id = (*id).to_string();
            let app2 = app.clone();
            let key2 = key.clone();
            tokio::task::spawn_blocking(move || app2.revoke_and_hold(&key2, &tenant, &id))
                .await
                .map_err(|_| Error::Internal)??;
            Ok(reply(204, JSON, Bytes::new()))
        }
        (&Method::GET, ["v1", "status"]) => {
            // Bound the *whole* snapshot — authorization plus both read-only
            // scans — behind one status permit. A status flood (authenticated
            // or not) is refused 503 when the bound is saturated, so it can
            // never exhaust the blocking pool. Default-deny authorization still
            // applies: the tenant comes only from the active credential's
            // grant, never from a parameter.
            let permit = app
                .status_permits()
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Unavailable)?;
            let app2 = app.clone();
            let now = crate::now_ns();
            let (tenant, logs, spans, logs_vis, spans_vis) =
                tokio::task::spawn_blocking(move || {
                    // Own the permit inside the blocking work: it is released
                    // only when the scan completes, even if this request
                    // future is cancelled (10 s connection timeout or a
                    // disconnect), so the bound cannot leak (B2).
                    let _permit = permit;
                    let grant = app2.authority().authorize_status(&key)?;
                    let logs = app2
                        .logs()
                        .tenant_status(grant.tenant_id, now)
                        .map_err(|_| Error::Internal)?;
                    let spans = app2
                        .spans()
                        .tenant_status(grant.tenant_id, now)
                        .map_err(|_| Error::Internal)?;
                    Ok::<_, Error>((
                        grant.tenant_id,
                        logs,
                        spans,
                        app2.sink_visibility(false),
                        app2.sink_visibility(true),
                    ))
                })
                .await
                .map_err(|_| Error::Internal)??;
            Ok(json_reply(
                200,
                crate::status::response(tenant, &logs, &spans, logs_vis, spans_vis),
            ))
        }
        _ => Err(Error::Missing),
    }
}
