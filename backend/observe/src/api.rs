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
            tokio::task::spawn_blocking(move || {
                authority.owner(&key)?;
                authority.create_tenant(&key, spec)
            })
            .await
            .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!({"outcome": "created"})))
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
        _ => Err(Error::Missing),
    }
}
