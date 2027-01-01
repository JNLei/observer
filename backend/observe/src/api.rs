//! Authority management API (bootstrap, tenants, credentials, revocation, listing
//! of tenants, service accounts and agents, service-account grants, agents' tasks, and
//! disabling; members with their grants and tokens).
//!
//! Port of the v0.3 management endpoints only; the Evidence/query/delivery API
//! is out of scope for I3a. All writes go through `spawn_blocking` because they
//! hit the synchronous-FULL authority database.

use crate::{
    authority::{
        public_id_ok, AgentConfig, AtRevision, Authority, CredentialConfig, GrantChange,
        MemberConfig, PrincipalKind, ServiceAccountConfig, TaskConfig, TenantConfig,
    },
    ingest::{self, json_reply, reply, App, JSON},
    log_read, Error, Result,
};
use bytes::Bytes;
use http_body_util::Full;
use hyper::header::{HeaderMap, HeaderValue};
use hyper::{body::Incoming, Method, Request, Response};
use observer_ingest_log::IngestLog;
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

type Reply = Response<Full<Bytes>>;

/// On a listing reply: more entries follow. Sent back unchanged on the next
/// request, it continues after the last entry.
const CONTINUATION: &str = "x-observe-continuation";

/// Where a listing starts: after this public id, or at the beginning.
fn position(headers: &HeaderMap) -> Result<String> {
    match ingest::single(headers, CONTINUATION)? {
        None => Ok(String::new()),
        Some(id) if public_id_ok(id) => Ok(id.to_owned()),
        Some(_) => Err(Error::Invalid),
    }
}

/// Run a listing under a permit of the bound it shares with `GET /v1/status`.
/// The permit lives as long as the blocking work, even if the caller leaves.
async fn read<T: Send + 'static>(
    app: &App,
    f: impl FnOnce(&Authority) -> Result<T> + Send + 'static,
) -> Result<T> {
    let permit = app
        .status_permits()
        .clone()
        .try_acquire_owned()
        .map_err(|_| Error::Unavailable)?;
    let authority = app.authority().clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        f(&authority)
    })
    .await
    .map_err(|_| Error::Internal)?
}

/// Run a change to its end, even if the caller leaves.
async fn write<T: Send + 'static>(
    app: &App,
    f: impl FnOnce(&Authority) -> Result<T> + Send + 'static,
) -> Result<T> {
    let authority = app.authority().clone();
    tokio::task::spawn_blocking(move || f(&authority))
        .await
        .map_err(|_| Error::Internal)?
}

/// A page that cannot name what follows it is refused, not passed off as the last.
fn page_reply(body: Value, next: Option<String>) -> Result<Reply> {
    let mut reply = json_reply(200, body);
    if let Some(next) = next {
        let next = HeaderValue::from_str(&next).map_err(|_| Error::Unavailable)?;
        reply.headers_mut().insert(CONTINUATION, next);
    }
    Ok(reply)
}

fn disabled_reply(revision: i64) -> Reply {
    json_reply(
        200,
        json!({"policy_revision": revision, "state": "disabled"}),
    )
}

/// The routes below `members` of one tenant.
async fn members(
    app: &App,
    req: Request<Incoming>,
    key: crate::Key,
    method: Method,
    tenant: String,
    rest: &[String],
) -> Result<Reply> {
    let rest: Vec<_> = rest.iter().map(String::as_str).collect();
    let member = rest.first().map(|id| id.to_string()).unwrap_or_default();
    match (method, rest.as_slice()) {
        (Method::GET, []) => {
            let after = position(req.headers())?;
            let (revision, page) = read(app, move |a| a.members(&key, &tenant, &after)).await?;
            let body = json!({"policy_revision": revision, "members": page.items});
            page_reply(body, page.next)
        }
        (Method::POST, []) => {
            let spec: MemberConfig = ingest::json_body(req).await?;
            let created = write(app, move |a| a.create_member(&key, &tenant, spec)).await?;
            Ok(json_reply(201, json!(created)))
        }
        (Method::GET, [_, "grants"]) => {
            let held = read(app, move |a| a.member_grants(&key, &tenant, &member)).await?;
            Ok(json_reply(200, json!(held)))
        }
        (Method::POST, [_, "grants"]) => {
            let change: GrantChange = ingest::json_body(req).await?;
            let revision = write(app, move |a| {
                a.change_member_grants(&key, &tenant, &member, &change)
            })
            .await?;
            Ok(json_reply(200, json!({"policy_revision": revision})))
        }
        (Method::POST, [_, "replace-token"]) => {
            let at: AtRevision = ingest::json_body(req).await?;
            let replaced = write(app, move |a| {
                a.replace_member_token(&key, &tenant, &member, at.expected_revision)
            })
            .await?;
            Ok(json_reply(201, json!(replaced)))
        }
        (Method::POST, [_, "revoke"]) => {
            let at: AtRevision = ingest::json_body(req).await?;
            let revision = write(app, move |a| {
                a.revoke_member(&key, &tenant, &member, at.expected_revision)
            })
            .await?;
            let body = json!({"policy_revision": revision, "state": "revoked"});
            Ok(json_reply(200, body))
        }
        _ => Err(Error::Missing),
    }
}

pub(crate) async fn api(app: Arc<App>, req: Request<Incoming>, _started: Instant) -> Result<Reply> {
    let path = req.uri().path().to_owned();
    let parts: Vec<_> = path.trim_start_matches('/').split('/').collect();
    let key = crate::Key::from_headers(req.headers())?;
    // Draft, and off by default: then these paths are as unknown as any other.
    if let (
        &Method::POST,
        ["api", "v1", "draft", "log-metadata", op @ ("query" | "fetch")],
        Some(reads),
    ) = (req.method(), parts.as_slice(), app.log_reads())
    {
        return log_read::read(&app, reads, key, req, *op == "fetch").await;
    }
    match (req.method(), parts.as_slice()) {
        (&Method::POST, ["api", "v1", "bootstrap"]) => {
            ingest::body(req, 0, Duration::from_secs(2)).await?;
            let authority = app.authority().clone();
            let owner = tokio::task::spawn_blocking(move || authority.bootstrap(&key))
                .await
                .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!(owner)))
        }
        (&Method::GET, ["api", "v1", "tenants"]) => {
            let after = position(req.headers())?;
            let page = read(&app, move |authority| authority.tenants(&key, &after)).await?;
            page_reply(json!({"tenants": page.items}), page.next)
        }
        (&Method::GET, ["api", "v1", "tenant-ids", tenant, "service-accounts"]) => {
            let after = position(req.headers())?;
            let tenant = (*tenant).to_string();
            let (revision, page) = read(&app, move |authority| {
                authority.tenant_principals(&key, &tenant, PrincipalKind::ServiceAccount, &after)
            })
            .await?;
            page_reply(
                json!({"policy_revision": revision, "service_accounts": page.items}),
                page.next,
            )
        }
        (&Method::POST, ["api", "v1", "tenant-ids", tenant, "service-accounts"]) => {
            let spec: ServiceAccountConfig = ingest::json_body(req).await?;
            let tenant = (*tenant).to_string();
            let authority = app.authority().clone();
            let created = tokio::task::spawn_blocking(move || {
                authority.create_service_account(&key, &tenant, spec)
            })
            .await
            .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!(created)))
        }
        (
            &Method::GET,
            ["api", "v1", "tenant-ids", tenant, "service-accounts", account, "grants"],
        ) => {
            let (tenant, account) = ((*tenant).to_string(), (*account).to_string());
            let held = read(&app, move |authority| {
                authority.account_grants(&key, &tenant, &account)
            })
            .await?;
            Ok(json_reply(200, json!(held)))
        }
        (
            &Method::POST,
            ["api", "v1", "tenant-ids", tenant, "service-accounts", account, "grants"],
        ) => {
            let change: GrantChange = ingest::json_body(req).await?;
            let (tenant, account) = ((*tenant).to_string(), (*account).to_string());
            let app2 = app.clone();
            // Runs to its end even if the caller leaves.
            let revision = tokio::task::spawn_blocking(move || {
                app2.change_grants(&key, &tenant, &account, &change)
            })
            .await
            .map_err(|_| Error::Internal)??;
            Ok(json_reply(200, json!({"policy_revision": revision})))
        }
        (
            &Method::POST,
            ["api", "v1", "tenant-ids", tenant, "service-accounts", account, "disable"],
        ) => {
            let spec: AtRevision = ingest::json_body(req).await?;
            let (tenant, account) = ((*tenant).to_string(), (*account).to_string());
            let app2 = app.clone();
            // Runs to its end even if the caller leaves.
            let revision = tokio::task::spawn_blocking(move || {
                app2.disable_service_account(&key, &tenant, &account, spec.expected_revision)
            })
            .await
            .map_err(|_| Error::Internal)??;
            Ok(disabled_reply(revision))
        }
        (&Method::GET, ["api", "v1", "tenant-ids", tenant, "agents"]) => {
            let after = position(req.headers())?;
            let tenant = (*tenant).to_string();
            let (revision, page) = read(&app, move |authority| {
                authority.tenant_principals(&key, &tenant, PrincipalKind::Agent, &after)
            })
            .await?;
            page_reply(
                json!({"policy_revision": revision, "agents": page.items}),
                page.next,
            )
        }
        (&Method::POST, ["api", "v1", "tenant-ids", tenant, "agents", agent, "disable"]) => {
            let spec: AtRevision = ingest::json_body(req).await?;
            let (tenant, agent) = ((*tenant).to_string(), (*agent).to_string());
            let authority = app.authority().clone();
            let revision = tokio::task::spawn_blocking(move || {
                authority.disable_agent(&key, &tenant, &agent, spec.expected_revision)
            })
            .await
            .map_err(|_| Error::Internal)??;
            Ok(disabled_reply(revision))
        }
        (method, ["api", "v1", "tenant-ids", tenant, "members", rest @ ..]) => {
            let (method, tenant) = (method.clone(), (*tenant).to_string());
            let rest: Vec<_> = rest.iter().map(|part| part.to_string()).collect();
            members(&app, req, key, method, tenant, &rest).await
        }
        (&Method::POST, ["api", "v1", "tenant-ids", tenant, "agents"]) => {
            let spec: AgentConfig = ingest::json_body(req).await?;
            let tenant = (*tenant).to_string();
            let authority = app.authority().clone();
            let created =
                tokio::task::spawn_blocking(move || authority.create_agent(&key, &tenant, spec))
                    .await
                    .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!(created)))
        }
        (&Method::POST, ["api", "v1", "tenant-ids", tenant, "agents", agent, "tasks"]) => {
            let spec: TaskConfig = ingest::json_body(req).await?;
            let (tenant, agent) = ((*tenant).to_string(), (*agent).to_string());
            let authority = app.authority().clone();
            let task = tokio::task::spawn_blocking(move || {
                authority.issue_task(&key, &tenant, &agent, spec)
            })
            .await
            .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!(task)))
        }
        (&Method::DELETE, ["api", "v1", "tenant-ids", tenant, "tasks", task]) => {
            ingest::body(req, 0, Duration::from_secs(2)).await?;
            let (tenant, task) = ((*tenant).to_string(), (*task).to_string());
            let authority = app.authority().clone();
            tokio::task::spawn_blocking(move || authority.revoke_task(&key, &tenant, &task))
                .await
                .map_err(|_| Error::Internal)??;
            Ok(reply(204, JSON, Bytes::new()))
        }
        (
            &Method::POST,
            ["api", "v1", "tenant-ids", tenant, "credentials", credential, "rotate"],
        ) => {
            ingest::body(req, 0, Duration::from_secs(2)).await?;
            let (tenant, original) = ((*tenant).to_string(), (*credential).to_string());
            let authority = app.authority().clone();
            let credential =
                tokio::task::spawn_blocking(move || authority.rotate(&key, &tenant, &original))
                    .await
                    .map_err(|_| Error::Internal)??;
            Ok(json_reply(201, json!(credential)))
        }
        (&Method::POST, ["api", "v1", "tenants"]) => {
            let spec: TenantConfig = ingest::json_body(req).await?;
            let authority = app.authority().clone();
            let id = tokio::task::spawn_blocking(move || authority.create_tenant(&key, spec))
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
            // grant, the membership or the agent's task, never from a parameter.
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
                    let access = app2.authority().status_access(&key)?;
                    let logs = app2
                        .logs()
                        .tenant_status(access.tenant_id, now)
                        .map_err(|_| Error::Internal)?;
                    let spans = app2
                        .spans()
                        .tenant_status(access.tenant_id, now)
                        .map_err(|_| Error::Internal)?;
                    app2.authority().recheck_status(&access)?;
                    Ok::<_, Error>((
                        access.tenant_id,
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
