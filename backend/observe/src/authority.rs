//! Operator-owned metadata and authorization.
//!
//! Only this module constructs a tenant grant. Tenant, credential and capture
//! policy are resolved from the authenticated bearer; nothing client-supplied
//! (headers, resource attributes, record attributes) ever selects a tenant.
//!
//! Port of the v0.3 `authority.rs` with three changes:
//! * tenants and credentials get stable numeric ids (the ingest-log
//!   [`TenantId`]/[`CredentialId`] keys) while keeping the public string id
//!   for provenance;
//! * revocation sets `revoked_at` instead of deleting the row, so already
//!   committed batches stay attributable (held, never dropped);
//! * a per-tenant `policy_version` is recorded with every grant and stored on
//!   each committed batch.
//!
//! Identity model (M3, ADR-026): tenants and principals have an immutable
//! numeric key, a random opaque public id and a name that is only a label.
//! Numeric tenant keys scope the ingest logs and never change. A principal is
//! an installation-wide human, the first owner; a member, which is a human belonging
//! to one tenant for good; or a service account or agent belonging to one tenant. Every
//! credential acts for a service account, and a member has one token of its own.
//! An agent has no credential of its own. It acts only through a task token, which
//! a human delegates to it for minutes and which can only read its tenant's status.
//!
//! Decisions: each needs an explicit grant binding principal, tenant, action and
//! resource, read together with the current credential and principal state in one
//! statement or transaction. Nothing is cached and there is no owner bypass. A
//! credential's P1 permissions only narrow what its principal was granted.

use crate::{
    clock::{domain, elapsed},
    now_ns, Error, Result,
};
use hyper::header::{HeaderMap, AUTHORIZATION};
use observer_ingest_log::SqliteLog;
use rusqlite::{
    params, Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, DirBuilder, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

/// Acceptable tenant/service names: 1-48 lowercase `[a-z0-9_-]`, no leading
/// digit. Kept strict so names can be used in filesystem paths and headers.
pub fn name_ok(s: &str) -> bool {
    (1..=48).contains(&s.len())
        && s.as_bytes()[0].is_ascii_lowercase()
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

pub fn random_hex<const N: usize>() -> Result<String> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes).map_err(|_| Error::Internal)?;
    Ok(hex::encode(bytes))
}

/// A hashed bearer. The raw token is never retained: only its SHA-256 digest
/// reaches the database.
#[derive(Clone)]
pub struct Key([u8; 32]);

impl Key {
    fn from_secret(secret: &[u8]) -> Self {
        Self(Sha256::digest(secret).into())
    }

    /// Build a key from a raw 64-hex token (operator use, bootstrap, tests).
    pub fn from_token(secret: &str) -> Result<Self> {
        if secret.len() != 64 || !secret.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Unauthenticated);
        }
        Ok(Self::from_secret(secret.as_bytes()))
    }

    /// Parse exactly one `Authorization: Bearer <64-hex>` header value.
    pub fn from_headers(headers: &HeaderMap) -> Result<Self> {
        let mut values = headers.get_all(AUTHORIZATION).iter();
        let secret = values
            .next()
            .and_then(|s| s.as_bytes().strip_prefix(b"Bearer "))
            .ok_or(Error::Unauthenticated)?;
        if values.next().is_some() {
            return Err(Error::Unauthenticated);
        }
        let secret = std::str::from_utf8(secret).map_err(|_| Error::Unauthenticated)?;
        Self::from_token(secret)
    }
}

/// Capture policy. Metadata-only is the default and withholds content (bodies,
/// attribute values, span names, events, links, status messages); Full is the
/// explicit opt-in that preserves typed content (still subject to redaction).
#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Debug, Default)]
#[serde(rename_all = "snake_case")]
pub enum Capture {
    #[default]
    MetadataOnly,
    Full,
}

/// Ingest permission a credential is issued with (P1 API).
#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    IngestLogs,
    IngestSpans,
}

/// Everything a grant can allow. Each is one `action` on one kind of `resource`,
/// bound to one tenant except [`Permission::CreateTenant`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Permission {
    IngestLogs,
    IngestSpans,
    ReadStatus,
    CreateTenant,
    IssueCredential,
    RevokeCredential,
    DiscoverTenant,
    DiscoverServiceAccounts,
    /// See and change service accounts' grants.
    ChangeGrants,
    CreateAgent,
    /// Give an agent a task that reads status. Takes [`Permission::ReadStatus`] too.
    DelegateStatus,
    /// End a task that someone else delegated.
    RevokeTask,
    DiscoverAgents,
    DisableAgents,
    DisableServiceAccounts,
    /// List and create members, change their grants, replace their tokens and revoke them.
    ManageMembers,
    /// Read the event time and severity number of the tenant's own logs, and nothing else
    /// about them. Only for service accounts, through [`Authority::issue_log_reader`].
    ReadLogMetadata,
    /// Give service accounts [`Permission::ReadLogMetadata`] and issue credentials for it.
    /// Holding this does not include reading.
    GrantLogMetadata,
}

impl Permission {
    /// `(action, resource)` as stored in `grants`.
    fn parts(self) -> (&'static str, &'static str) {
        match self {
            Self::IngestLogs => ("ingest", "logs"),
            Self::IngestSpans => ("ingest", "spans"),
            Self::ReadStatus => ("read", "status"),
            Self::CreateTenant => ("create", "tenants"),
            Self::IssueCredential => ("issue", "credentials"),
            Self::RevokeCredential => ("revoke", "credentials"),
            Self::DiscoverTenant => ("discover", "tenant"),
            Self::DiscoverServiceAccounts => ("discover", "service_accounts"),
            Self::ChangeGrants => ("change", "grants"),
            Self::CreateAgent => ("create", "agents"),
            Self::DelegateStatus => ("delegate", "status"),
            Self::RevokeTask => ("revoke", "tasks"),
            Self::DiscoverAgents => ("discover", "agents"),
            Self::DisableAgents => ("disable", "agents"),
            Self::DisableServiceAccounts => ("disable", "service_accounts"),
            Self::ManageMembers => ("manage", "members"),
            Self::ReadLogMetadata => ("read", "log_metadata"),
            Self::GrantLogMetadata => ("grant", "log_metadata"),
        }
    }

    /// SQL: whether principal row `p` holds this permission on tenant row `t`.
    fn held_sql(self) -> String {
        let (action, resource) = self.parts();
        format!(
            "EXISTS(SELECT 1 FROM grants g WHERE g.principal_id=p.id
                AND g.tenant_id=t.id AND g.action='{action}' AND g.resource='{resource}')"
        )
    }

    /// SQL: whether [`ACTIVE_CREDENTIAL`] row `c` may use this permission, i.e.
    /// its principal holds the grant and the credential's own scope includes it.
    /// P1 let every credential read its tenant's status, and none manage. One for log
    /// metadata does that alone, and only under the very grant it was issued for: the
    /// same right given back later is another grant.
    fn allowed_sql(self) -> String {
        let scope = match self {
            Self::IngestLogs => "c.ingest_logs",
            Self::IngestSpans => "c.ingest_spans",
            Self::ReadStatus => "c.log_metadata_grant IS NULL",
            Self::ReadLogMetadata => {
                "EXISTS(SELECT 1 FROM grants s WHERE s.id=c.log_metadata_grant
                    AND s.principal_id=p.id AND s.tenant_id=t.id
                    AND s.action='read' AND s.resource='log_metadata')"
            }
            Self::CreateTenant
            | Self::IssueCredential
            | Self::RevokeCredential
            | Self::DiscoverTenant
            | Self::DiscoverServiceAccounts
            | Self::ChangeGrants
            | Self::CreateAgent
            | Self::DelegateStatus
            | Self::RevokeTask
            | Self::DiscoverAgents
            | Self::DisableAgents
            | Self::DisableServiceAccounts
            | Self::ManageMembers
            | Self::GrantLogMetadata => "0",
        };
        format!("({scope} AND {})", self.held_sql())
    }
}

impl From<Action> for Permission {
    fn from(action: Action) -> Self {
        match action {
            Action::IngestLogs => Self::IngestLogs,
            Action::IngestSpans => Self::IngestSpans,
        }
    }
}

/// The kinds of principal that belong to one tenant by themselves. A human belongs to
/// one through its row in `members` instead, unless it is the first owner. Neither the kind nor the tenant of
/// a principal ever changes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PrincipalKind {
    Agent,
    ServiceAccount,
}

impl PrincipalKind {
    /// As stored in `principals`.
    fn name(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::ServiceAccount => "service_account",
        }
    }

    fn discover(self) -> Permission {
        match self {
            Self::Agent => Permission::DiscoverAgents,
            Self::ServiceAccount => Permission::DiscoverServiceAccounts,
        }
    }

    fn disable(self) -> Permission {
        match self {
            Self::Agent => Permission::DisableAgents,
            Self::ServiceAccount => Permission::DisableServiceAccounts,
        }
    }
}

/// What a [`GrantChange`] can add or remove: only what a service account's
/// credentials can use, never a management permission. Adding
/// [`AccountPermission::ReadLogMetadata`] takes [`Permission::GrantLogMetadata`] too.
#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum AccountPermission {
    IngestLogs,
    IngestSpans,
    ReadStatus,
    ReadLogMetadata,
}

impl AccountPermission {
    const ALL: [Self; 4] = [
        Self::IngestLogs,
        Self::IngestSpans,
        Self::ReadStatus,
        Self::ReadLogMetadata,
    ];
}

impl From<AccountPermission> for Permission {
    fn from(permission: AccountPermission) -> Self {
        match permission {
            AccountPermission::IngestLogs => Self::IngestLogs,
            AccountPermission::IngestSpans => Self::IngestSpans,
            AccountPermission::ReadStatus => Self::ReadStatus,
            AccountPermission::ReadLogMetadata => Self::ReadLogMetadata,
        }
    }
}

/// A strict change to one service account's grants: everything in `remove` must
/// be held and nothing in `add`, or none of it is made.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrantChange {
    /// The tenant's policy revision that the caller based this change on.
    pub expected_revision: i64,
    #[serde(default)]
    pub add: Vec<AccountPermission>,
    #[serde(default)]
    pub remove: Vec<AccountPermission>,
}

impl GrantChange {
    /// At least one permission, and each named once. That bounds the change too.
    fn well_formed(&self) -> bool {
        let named = |p| {
            self.add
                .iter()
                .chain(&self.remove)
                .filter(|n| **n == p)
                .count()
        };
        let counts = AccountPermission::ALL.map(named);
        counts.iter().all(|n| *n <= 1) && counts.contains(&1)
    }

    pub(crate) fn names(&self, permission: AccountPermission) -> bool {
        self.add.contains(&permission) || self.remove.contains(&permission)
    }
}

/// The grants of a service account or member, and the policy revision they were read at.
#[derive(Serialize)]
pub(crate) struct AccountGrants {
    pub policy_revision: i64,
    pub state: &'static str,
    pub grants: Vec<AccountPermission>,
}

/// Who changes a grant and through what, as recorded in `grant_audit`.
#[derive(Clone, Copy)]
enum By {
    TenantCreation(i64),
    FirstIssue(i64),
    GrantChange(i64),
    AgentCreation(i64),
    /// The local operator, who is not a principal.
    Operator,
}

impl By {
    fn parts(self) -> (&'static str, Option<i64>) {
        match self {
            Self::TenantCreation(actor) => ("create_tenant", Some(actor)),
            Self::FirstIssue(actor) => ("issue_credential", Some(actor)),
            Self::GrantChange(actor) => ("change_grants", Some(actor)),
            Self::AgentCreation(actor) => ("create_agent", Some(actor)),
            Self::Operator => ("operator", None),
        }
    }
}

/// A service account or member named by a caller that may change its grants.
struct PolicyTarget {
    manager: i64,
    tenant: i64,
    principal: i64,
    /// Whether a service account is disabled or a member revoked.
    over: bool,
    revision: i64,
}

impl PolicyTarget {
    /// Only an active principal can be changed, and only on a current view.
    fn check(&self, expected_revision: i64) -> Result<()> {
        if self.over || self.revision != expected_revision {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

/// SQL: credentials that may act at all. Neither the credential nor its service
/// account is withdrawn, and both belong to the same tenant.
const ACTIVE_CREDENTIAL: &str = "credentials c JOIN tenants t ON t.id=c.tenant_id
    JOIN principals p ON p.id=c.principal_id AND p.tenant_id=c.tenant_id
        AND p.kind='service_account' AND p.disabled_at IS NULL AND c.revoked_ns IS NULL";

/// SQL: members that may act at all: not revoked, and so with a token.
const ACTIVE_MEMBER: &str = "members m JOIN tenants t ON t.id=m.tenant_id
    JOIN principals p ON p.id=m.principal_id AND p.kind='human' AND p.first_owner=0
        AND p.disabled_at IS NULL AND m.revoked_ns IS NULL";

/// Resolved, trusted grant produced only by [`Authority::authorize`].
#[derive(Clone, Debug)]
pub struct Grant {
    /// Numeric tenant id (ingest-log key).
    pub tenant_id: u64,
    /// Numeric credential id (ingest-log key).
    pub credential_id: u64,
    /// Public credential id string (provenance / producer id).
    pub public_id: String,
    pub service: String,
    pub capture: Capture,
    pub policy_version: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TenantConfig {
    pub tenant: String,
    #[serde(default)]
    pub capture: Capture,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialConfig {
    pub service: String,
    pub permissions: Vec<Action>,
}

/// One-time issue response: the only place a raw token is ever handed out.
#[derive(Serialize)]
pub struct Credential {
    pub id: String,
    pub token: String,
    /// Opaque public id of the principal the token acts for.
    pub principal: String,
}

/// A new credential for reading log metadata, from [`Authority::issue_log_reader`].
pub struct IssuedLogReader {
    pub credential: Credential,
    pub policy_revision: i64,
}

/// One read of log metadata that was allowed when it began: only its tenant's logs, and
/// of each only the event time and severity number. Only
/// [`Authority::log_metadata_access`] makes one.
///
/// It is not a permission to go on. Call [`Authority::recheck_log_metadata`] before each
/// query, page and fetch, and let the result out only through
/// [`Authority::release_log_metadata`].
pub struct LogMetadataAccess {
    key: Key,
    reader: LogReader,
}

impl LogMetadataAccess {
    /// The only tenant whose logs may be read (ingest-log key).
    pub fn tenant_id(&self) -> u64 {
        self.reader.tenant as u64
    }

    /// Public id of the service account that reads.
    pub fn principal(&self) -> &str {
        &self.reader.principal
    }
}

#[derive(PartialEq, Eq)]
struct LogReader {
    credential: i64,
    grant: i64,
    tenant: i64,
    principal: String,
}

/// SQL: whether principal ?2 holds a grant of action ?3 on resource ?4 for tenant
/// row `t`. COALESCE and the bare `+t.id` are what let SQLite use all of index
/// `grants_binding`. Otherwise each tenant costs a scan of the owner's grants,
/// while ingest waits for the authority.
const GRANTED_ON_T: &str = "EXISTS(SELECT 1 FROM grants g WHERE g.principal_id=?2
    AND COALESCE(g.tenant_id,0)=+t.id AND g.action=?3 AND g.resource=?4)";

/// Most entries in one page of a listing.
const PAGE: usize = 100;

/// One page of a listing, in public id order.
pub(crate) struct Page<T> {
    pub items: Vec<T>,
    /// The last public id of this page, if there are more entries after it.
    pub next: Option<String>,
}

impl<T> Page<T> {
    /// From up to `PAGE + 1` rows: the extra one only shows that more follow.
    fn new(mut items: Vec<T>, id: impl Fn(&T) -> &str) -> Self {
        let more = items.len() > PAGE;
        items.truncate(PAGE);
        let next = items.last().filter(|_| more).map(|i| id(i).to_owned());
        Self { items, next }
    }
}

#[derive(Serialize)]
pub(crate) struct TenantEntry {
    pub id: String,
    pub name: String,
    pub policy_revision: i64,
}

#[derive(Serialize)]
pub(crate) struct PrincipalEntry {
    pub id: String,
    pub name: String,
    pub state: &'static str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServiceAccountConfig {
    pub name: String,
}

#[derive(Serialize)]
pub(crate) struct CreatedPrincipal {
    #[serde(flatten)]
    pub account: PrincipalEntry,
    pub policy_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AgentConfig {
    pub name: String,
    pub expected_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MemberConfig {
    pub name: String,
    pub expected_revision: i64,
}

/// Reply to creating a member. Only this and [`ReplacedToken`] ever hold its token.
#[derive(Serialize)]
pub(crate) struct CreatedMember {
    #[serde(flatten)]
    pub member: CreatedPrincipal,
    pub token: String,
}

#[derive(Serialize)]
pub(crate) struct ReplacedToken {
    pub token: String,
    pub policy_revision: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TaskConfig {
    /// Label of the task, by the rules of [`name_ok`].
    pub task: String,
    pub expected_revision: i64,
    #[serde(default = "default_lifetime")]
    pub lifetime_seconds: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AtRevision {
    pub expected_revision: i64,
}

/// A disabled principal.
#[derive(Debug)]
pub(crate) struct Disabled {
    /// The tenant's policy revision now.
    pub policy_revision: i64,
    /// Every credential it ever had, as ingest-log keys. Agents have none.
    pub credentials: Vec<(u64, u64)>,
}

/// A principal named by a caller that may disable it.
struct DisableTarget {
    manager: i64,
    tenant: i64,
    principal: i64,
    disabled: bool,
    revision: i64,
}

/// Task lifetimes in seconds (owner decision, 2026-12-27). The database enforces
/// the longest too.
const MAX_LIFETIME: i64 = 15 * 60;
fn default_lifetime() -> i64 {
    5 * 60
}

/// One-time reply to a delegation: the only place its token is ever handed out.
#[derive(Serialize)]
pub(crate) struct IssuedTask {
    pub id: String,
    pub token: String,
    pub agent: String,
    pub task: String,
    pub scope: &'static str,
    /// Milliseconds since the Unix epoch. The token is refused from then on.
    pub expires_at_ms: i64,
}

/// Permission to read one tenant's status, from [`Authority::status_access`].
pub(crate) struct StatusAccess {
    pub tenant_id: u64,
    basis: StatusBasis,
}

/// What a [`StatusAccess`] rests on.
enum StatusBasis {
    /// The credential of a service account or the token of a member.
    Bearer(Key),
    /// An agent's task.
    Task(i64),
}

/// SQL: tasks that may be used, apart from their expiry. Nobody ended the task, the
/// agent and the human who delegated it are active, and both still hold in its
/// tenant what it takes. Ending is permanent, so this never turns true again.
const ACTIVE_TASK: &str = "agent_tasks k
    JOIN principals a ON a.id=k.agent_id AND a.tenant_id=k.tenant_id
        AND a.kind='agent' AND a.disabled_at IS NULL
    JOIN principals d ON d.id=k.delegator_id AND d.kind='human' AND d.disabled_at IS NULL
        AND k.ended_ns IS NULL AND k.scope='read:status'
        AND EXISTS(SELECT 1 FROM grants g WHERE g.principal_id=a.id
            AND g.tenant_id=k.tenant_id AND g.action='read' AND g.resource='status')
        AND EXISTS(SELECT 1 FROM grants g WHERE g.principal_id=d.id
            AND g.tenant_id=k.tenant_id AND g.action='read' AND g.resource='status')
        AND EXISTS(SELECT 1 FROM grants g WHERE g.principal_id=d.id
            AND g.tenant_id=k.tenant_id AND g.action='delegate' AND g.resource='status')";

/// Whether `s` has the form of a public id: 32 lowercase hex digits.
pub(crate) fn public_id_ok(s: &str) -> bool {
    s.len() == 32 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Format 0 (P1). The upgrades below are always applied on top.
const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS meta (
    slot INTEGER PRIMARY KEY CHECK(slot=1),
    ticket BLOB,
    owner BLOB
);
CREATE TABLE IF NOT EXISTS tenants (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    capture INTEGER NOT NULL CHECK(capture IN (0,1)),
    policy_version INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS credentials (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_id TEXT NOT NULL UNIQUE,
    digest BLOB NOT NULL UNIQUE,
    tenant_id INTEGER NOT NULL REFERENCES tenants(id),
    service TEXT NOT NULL,
    ingest_logs INTEGER NOT NULL CHECK(ingest_logs IN (0,1)),
    ingest_spans INTEGER NOT NULL CHECK(ingest_spans IN (0,1)),
    revoked_at INTEGER,
    policy_version INTEGER NOT NULL
);
"#;

/// Authority format, in `PRAGMA user_version`. A newer one is refused.
const FORMAT: i64 = 11;

/// Format 0 to 1: identities. A P1 binary could still write to format 1, so its
/// rows may lack them until [`BACKFILL`].
const UPGRADE_1: &str = r#"
CREATE TABLE principals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN ('human','service_account')),
    tenant_id INTEGER REFERENCES tenants(id),
    name TEXT NOT NULL,
    first_owner INTEGER NOT NULL DEFAULT 0 CHECK(first_owner IN (0,1)),
    CHECK((kind='human') = (tenant_id IS NULL)),
    CHECK(first_owner=0 OR kind='human'),
    UNIQUE(tenant_id, name)
);
CREATE UNIQUE INDEX principals_first_owner ON principals(first_owner) WHERE first_owner=1;
ALTER TABLE tenants ADD COLUMN public_id TEXT;
CREATE UNIQUE INDEX tenants_public_id ON tenants(public_id);
ALTER TABLE credentials ADD COLUMN principal_id INTEGER REFERENCES principals(id);
PRAGMA user_version=1;
"#;

/// Give every row lacking one its identity, leaving existing ones alone.
/// Credentials of one tenant with the same `service` share a service account.
const BACKFILL: &str = r#"
UPDATE tenants SET public_id=lower(hex(randomblob(16))) WHERE public_id IS NULL;
INSERT INTO principals(public_id,kind,tenant_id,name)
    SELECT lower(hex(randomblob(16))),'service_account',tenant_id,service
    FROM (SELECT DISTINCT tenant_id,service FROM credentials WHERE principal_id IS NULL)
    WHERE true ON CONFLICT(tenant_id,name) DO NOTHING;
UPDATE credentials SET principal_id=(SELECT p.id FROM principals p
        WHERE p.tenant_id=credentials.tenant_id AND p.name=credentials.service)
    WHERE principal_id IS NULL;
INSERT INTO principals(public_id,kind,name,first_owner)
    SELECT lower(hex(randomblob(16))),'human','owner',1
    WHERE EXISTS(SELECT 1 FROM meta WHERE owner IS NOT NULL)
    ON CONFLICT(first_owner) WHERE first_owner=1 DO NOTHING;
"#;

/// Format 1 to 2: grants and policy revisions.
///
/// Older binaries do not enforce either, so two columns they need are renamed:
/// their `serve` and `recover-owner` then fail instead of ignoring the policy.
///
/// Triggers advance a tenant's `policy_version` in the same transaction as any
/// change that can affect its ingest or status decisions, whoever makes it, and
/// refuse to move it back. `capture_revision` is the revision that last changed
/// the capture policy: anything prepared earlier must not be committed.
const UPGRADE_2: &str = r#"
ALTER TABLE credentials RENAME COLUMN revoked_at TO revoked_ns;
ALTER TABLE meta RENAME COLUMN owner TO owner_digest;
ALTER TABLE principals ADD COLUMN disabled_at INTEGER;
ALTER TABLE tenants ADD COLUMN capture_revision INTEGER NOT NULL DEFAULT 1;
CREATE TABLE grants (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER REFERENCES tenants(id),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
        'create:tenants','issue:credentials','revoke:credentials')),
    CHECK((tenant_id IS NULL) = (resource='tenants'))
);
CREATE UNIQUE INDEX grants_binding
    ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
INSERT INTO grants(principal_id,tenant_id,action,resource)
    SELECT principal_id,tenant_id,'ingest','logs' FROM credentials
        WHERE ingest_logs=1 AND revoked_ns IS NULL
    UNION SELECT principal_id,tenant_id,'ingest','spans' FROM credentials
        WHERE ingest_spans=1 AND revoked_ns IS NULL
    UNION SELECT principal_id,tenant_id,'read','status' FROM credentials
        WHERE revoked_ns IS NULL;

CREATE TRIGGER policy_monotonic BEFORE UPDATE OF policy_version ON tenants
    WHEN NEW.policy_version < OLD.policy_version
    BEGIN SELECT RAISE(ABORT,'policy revision moved back'); END;
CREATE TRIGGER policy_capture AFTER UPDATE OF capture ON tenants
    WHEN NEW.capture <> OLD.capture
    BEGIN UPDATE tenants SET policy_version=policy_version+1,
        capture_revision=policy_version+1 WHERE id=NEW.id; END;
CREATE TRIGGER policy_credential_new AFTER INSERT ON credentials
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_credential AFTER UPDATE ON credentials
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_principal AFTER UPDATE ON principals WHEN NEW.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_grant_new AFTER INSERT ON grants WHEN NEW.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_grant_gone AFTER DELETE ON grants WHEN OLD.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=OLD.tenant_id; END;
CREATE TRIGGER grants_immutable BEFORE UPDATE ON grants
    BEGIN SELECT RAISE(ABORT,'grants are added or removed, not changed'); END;
PRAGMA user_version=2;
"#;

/// The first owner's grants, bound to every existing tenant one by one. Used
/// once, when that principal is created or upgraded; later tenants add theirs.
const OWNER_GRANTS: &str = r#"
INSERT INTO grants(principal_id,tenant_id,action,resource)
    SELECT id,NULL,'create','tenants' FROM principals WHERE first_owner=1
    UNION ALL SELECT p.id,t.id,a.action,'credentials'
        FROM principals p, tenants t, (SELECT 'issue' AS action UNION ALL SELECT 'revoke') a
        WHERE p.first_owner=1;
"#;

/// Format 2 to 3: discovery grants. Format 2 cannot store them, so its `grants`
/// table is rebuilt with the same rows; dropping the old one fires no trigger.
const UPGRADE_3: &str = r#"
CREATE TABLE grants_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER REFERENCES tenants(id),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
        'create:tenants','issue:credentials','revoke:credentials',
        'discover:tenant','discover:service_accounts')),
    CHECK((tenant_id IS NULL) = (resource='tenants'))
);
INSERT INTO grants_new SELECT id,principal_id,tenant_id,action,resource FROM grants;
DROP TABLE grants;
ALTER TABLE grants_new RENAME TO grants;
CREATE UNIQUE INDEX grants_binding
    ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
CREATE TRIGGER policy_grant_new AFTER INSERT ON grants WHEN NEW.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_grant_gone AFTER DELETE ON grants WHEN OLD.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=OLD.tenant_id; END;
CREATE TRIGGER grants_immutable BEFORE UPDATE ON grants
    BEGIN SELECT RAISE(ABORT,'grants are added or removed, not changed'); END;
CREATE INDEX principals_page ON principals(tenant_id, public_id);
PRAGMA user_version=3;
"#;

/// The first owner's discovery grants, following the management grants it still
/// holds: any of them on a tenant shows that tenant, and issuing credentials
/// (which names service accounts) shows its service accounts. A tenant whose
/// management was withdrawn stays hidden. Used once, like [`OWNER_GRANTS`].
const DISCOVERY_GRANTS: &str = r#"
INSERT INTO grants(principal_id,tenant_id,action,resource)
    SELECT g.principal_id,g.tenant_id,'discover','tenant'
        FROM grants g JOIN principals p ON p.id=g.principal_id
        WHERE p.first_owner=1 AND g.resource='credentials'
    UNION SELECT g.principal_id,g.tenant_id,'discover','service_accounts'
        FROM grants g JOIN principals p ON p.id=g.principal_id
        WHERE p.first_owner=1 AND g.resource='credentials' AND g.action='issue';
"#;

/// Format 3 to 5: `grants` can also store `change:grants`, by the same kind of
/// rebuild, and changes to grants are recorded. Nobody is given the new grant: on
/// an existing tenant that takes [`Authority::allow_grant_changes`].
///
/// This is also what stops older binaries, whose issue route restores withdrawn
/// grants. Number 4 is skipped because an unreleased build with that route used it.
const UPGRADE_5: &str = r#"
CREATE TABLE grants_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER REFERENCES tenants(id),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
        'create:tenants','issue:credentials','revoke:credentials',
        'discover:tenant','discover:service_accounts','change:grants')),
    CHECK((tenant_id IS NULL) = (resource='tenants'))
);
INSERT INTO grants_new SELECT id,principal_id,tenant_id,action,resource FROM grants;
DROP TABLE grants;
ALTER TABLE grants_new RENAME TO grants;
CREATE UNIQUE INDEX grants_binding
    ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
CREATE TRIGGER policy_grant_new AFTER INSERT ON grants WHEN NEW.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_grant_gone AFTER DELETE ON grants WHEN OLD.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=OLD.tenant_id; END;
CREATE TRIGGER grants_immutable BEFORE UPDATE ON grants
    BEGIN SELECT RAISE(ABORT,'grants are added or removed, not changed'); END;
CREATE TABLE grant_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ns INTEGER NOT NULL,
    source TEXT NOT NULL
        CHECK(source IN ('create_tenant','issue_credential','change_grants','operator')),
    actor_id INTEGER REFERENCES principals(id),
    tenant_id INTEGER NOT NULL REFERENCES tenants(id),
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    change TEXT NOT NULL CHECK(change IN ('add','remove')),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    policy_revision INTEGER NOT NULL,
    CHECK((actor_id IS NULL) = (source='operator'))
);
CREATE TRIGGER grant_audit_kept BEFORE DELETE ON grant_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
CREATE TRIGGER grant_audit_unchanged BEFORE UPDATE ON grant_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
PRAGMA user_version=5;
"#;

/// Format 5 to 7: agents and their tasks. Names become unique per tenant and kind,
/// so that an agent and a service account may share one, and `grants` and
/// `grant_audit` can store what agents need. No row changes and nobody gains a right:
/// that takes [`Authority::allow_agent_tasks`].
///
/// SQLite can change no constraint in place, and other tables refer to `principals`.
/// So their foreign keys are checked at COMMIT instead, and the rows go back into a
/// table of the same name, which settles them. Both steps look up what refers to
/// each principal: `grants_binding` serves `grants`, and temporary indexes the rest.
/// The highest key each table ever gave is kept, so that none is given twice.
/// Dropping a table fires no trigger, but loses its own.
///
/// Older binaries tell principals apart by name alone and are stopped. Unreleased
/// builds used 6 for the first part of this; the same step upgrades what they wrote,
/// and stops them too, because they would not end tasks.
const UPGRADE_7: &str = r#"
PRAGMA defer_foreign_keys=ON;
CREATE TABLE upgrade_sequence AS SELECT name,seq FROM sqlite_sequence
    WHERE name IN ('principals','grants','grant_audit');
CREATE INDEX upgrade_credentials ON credentials(principal_id);
CREATE INDEX upgrade_audit_actor ON grant_audit(actor_id);
CREATE INDEX upgrade_audit_principal ON grant_audit(principal_id);
CREATE TABLE principals_old AS SELECT * FROM principals;
DROP TABLE principals;
CREATE TABLE principals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_id TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK(kind IN ('human','service_account','agent')),
    tenant_id INTEGER REFERENCES tenants(id),
    name TEXT NOT NULL,
    first_owner INTEGER NOT NULL DEFAULT 0 CHECK(first_owner IN (0,1)),
    disabled_at INTEGER,
    CHECK((kind='human') = (tenant_id IS NULL)),
    CHECK(first_owner=0 OR kind='human'),
    UNIQUE(tenant_id, kind, name)
);
INSERT INTO principals(id,public_id,kind,tenant_id,name,first_owner,disabled_at)
    SELECT id,public_id,kind,tenant_id,name,first_owner,disabled_at FROM principals_old;
DROP TABLE principals_old;
DROP INDEX upgrade_credentials;
DROP INDEX upgrade_audit_actor;
DROP INDEX upgrade_audit_principal;
CREATE UNIQUE INDEX principals_first_owner ON principals(first_owner) WHERE first_owner=1;
CREATE INDEX principals_page ON principals(tenant_id, kind, public_id);

CREATE TABLE grants_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER REFERENCES tenants(id),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
        'create:tenants','issue:credentials','revoke:credentials',
        'discover:tenant','discover:service_accounts','change:grants',
        'create:agents','delegate:status','revoke:tasks')),
    CHECK((tenant_id IS NULL) = (resource='tenants'))
);
INSERT INTO grants_new SELECT id,principal_id,tenant_id,action,resource FROM grants;
DROP TABLE grants;
ALTER TABLE grants_new RENAME TO grants;
CREATE UNIQUE INDEX grants_binding
    ON grants(principal_id, COALESCE(tenant_id,0), action, resource);

CREATE TABLE grant_audit_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ns INTEGER NOT NULL,
    source TEXT NOT NULL CHECK(source IN
        ('create_tenant','issue_credential','change_grants','create_agent','operator')),
    actor_id INTEGER REFERENCES principals(id),
    tenant_id INTEGER NOT NULL REFERENCES tenants(id),
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    change TEXT NOT NULL CHECK(change IN ('add','remove')),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    policy_revision INTEGER NOT NULL,
    CHECK((actor_id IS NULL) = (source='operator'))
);
INSERT INTO grant_audit_new SELECT id,at_ns,source,actor_id,tenant_id,principal_id,change,
    action,resource,policy_revision FROM grant_audit;
DROP TABLE grant_audit;
ALTER TABLE grant_audit_new RENAME TO grant_audit;

DELETE FROM sqlite_sequence WHERE name IN ('principals','grants','grant_audit');
INSERT INTO sqlite_sequence(name,seq) SELECT name,seq FROM upgrade_sequence;
DROP TABLE upgrade_sequence;

CREATE TABLE agent_tasks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    public_id TEXT NOT NULL UNIQUE,
    digest BLOB NOT NULL UNIQUE,
    tenant_id INTEGER NOT NULL REFERENCES tenants(id),
    agent_id INTEGER NOT NULL REFERENCES principals(id),
    delegator_id INTEGER NOT NULL REFERENCES principals(id),
    task TEXT NOT NULL,
    scope TEXT NOT NULL CHECK(scope='read:status'),
    issued_ns INTEGER NOT NULL,
    expires_ns INTEGER NOT NULL,
    ended_ns INTEGER,
    ended_reason TEXT CHECK(ended_reason IN
        ('revoked','expired','withdrawn','disabled','owner_recovery','upgrade')),
    ended_by INTEGER REFERENCES principals(id),
    CHECK(expires_ns-issued_ns BETWEEN 1 AND 900000000000),
    CHECK((ended_ns IS NULL) = (ended_reason IS NULL)),
    CHECK((ended_reason IS 'revoked') = (ended_by IS NOT NULL))
);
CREATE INDEX agent_tasks_agent ON agent_tasks(agent_id) WHERE ended_ns IS NULL;
CREATE INDEX agent_tasks_delegator ON agent_tasks(delegator_id) WHERE ended_ns IS NULL;
CREATE TABLE task_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ns INTEGER NOT NULL,
    event TEXT NOT NULL CHECK(event IN ('issue','read_status','end')),
    task_id INTEGER NOT NULL REFERENCES agent_tasks(id),
    actor_id INTEGER REFERENCES principals(id),
    reason TEXT,
    policy_revision INTEGER NOT NULL
);
"#;

/// The rules of format 7 on tables that an upgrade may have to replace, which drops
/// them: a later upgrade that does must put them back.
///
/// Whatever takes away something a task rests on ends the task in the same
/// transaction, whoever makes the change, and an ended task stays ended. So nothing
/// that is given back revives one. Issuing and ending are recorded by triggers for
/// the same reason. The rules on `grants` are in [`GRANT_RULES`].
const RULES_7: &str = r#"
CREATE TRIGGER policy_principal AFTER UPDATE ON principals WHEN NEW.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER grant_audit_kept BEFORE DELETE ON grant_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
CREATE TRIGGER grant_audit_unchanged BEFORE UPDATE ON grant_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;

CREATE TRIGGER task_principal AFTER UPDATE ON principals WHEN NEW.disabled_at IS NOT NULL
    BEGIN UPDATE agent_tasks SET ended_ns=CAST(unixepoch('subsec')*1000 AS INTEGER)*1000000,
            ended_reason='disabled'
        WHERE ended_ns IS NULL AND (agent_id=NEW.id OR delegator_id=NEW.id); END;
CREATE TRIGGER task_owner AFTER UPDATE OF owner_digest ON meta
    WHEN NEW.owner_digest IS NOT OLD.owner_digest
    BEGIN UPDATE agent_tasks SET ended_ns=CAST(unixepoch('subsec')*1000 AS INTEGER)*1000000,
            ended_reason='owner_recovery'
        WHERE ended_ns IS NULL; END;
CREATE TRIGGER task_unchanged BEFORE UPDATE ON agent_tasks
    WHEN OLD.ended_ns IS NOT NULL OR NEW.ended_ns IS NULL
        OR (NEW.id,NEW.public_id,NEW.digest,NEW.tenant_id,NEW.agent_id,NEW.delegator_id,
            NEW.task,NEW.scope,NEW.issued_ns,NEW.expires_ns)
        IS NOT (OLD.id,OLD.public_id,OLD.digest,OLD.tenant_id,OLD.agent_id,OLD.delegator_id,
            OLD.task,OLD.scope,OLD.issued_ns,OLD.expires_ns)
    BEGIN SELECT RAISE(ABORT,'a task can only be ended, once'); END;
CREATE TRIGGER task_kept BEFORE DELETE ON agent_tasks
    BEGIN SELECT RAISE(ABORT,'a task can only be ended, once'); END;
CREATE TRIGGER task_issued AFTER INSERT ON agent_tasks
    BEGIN INSERT INTO task_audit(at_ns,event,task_id,actor_id,policy_revision)
        SELECT NEW.issued_ns,'issue',NEW.id,NEW.delegator_id,policy_version
            FROM tenants WHERE id=NEW.tenant_id; END;
CREATE TRIGGER task_ended AFTER UPDATE ON agent_tasks
    BEGIN INSERT INTO task_audit(at_ns,event,task_id,actor_id,reason,policy_revision)
        SELECT NEW.ended_ns,'end',NEW.id,NEW.ended_by,NEW.ended_reason,policy_version
            FROM tenants WHERE id=NEW.tenant_id; END;
CREATE TRIGGER task_audit_kept BEFORE DELETE ON task_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
CREATE TRIGGER task_audit_unchanged BEFORE UPDATE ON task_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
PRAGMA user_version=7;
"#;

/// Format 7 to 8: bootstrap tickets expire, and what happens to them is recorded.
///
/// The time a ticket was issued is kept on both clocks, with the [`domain`] in which
/// the elapsed one was read. An unused ticket of an older format has no such time, so
/// it ends here, and only `recover-owner` issues another. The owner and all rights
/// stay as they are.
///
/// Older binaries would accept a ticket after its time and record nothing, and are
/// stopped.
const UPGRADE_8: &str = r#"
ALTER TABLE meta ADD COLUMN ticket_no INTEGER;
ALTER TABLE meta ADD COLUMN ticket_wall_ns INTEGER;
ALTER TABLE meta ADD COLUMN ticket_elapsed_ns INTEGER;
ALTER TABLE meta ADD COLUMN ticket_clock TEXT;
CREATE TABLE bootstrap_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ns INTEGER NOT NULL,
    event TEXT NOT NULL CHECK(event IN
        ('issue','redeem','expire','replace','invalidate','recover')),
    ticket_no INTEGER,
    reason TEXT CHECK(reason IN ('lifetime','clock','undated')),
    CHECK((ticket_no IS NULL) = (event IN ('invalidate','recover'))),
    CHECK((reason IS NOT NULL) = (event IN ('expire','invalidate')))
);
INSERT INTO bootstrap_audit(at_ns,event,reason)
    SELECT CAST(unixepoch('subsec')*1000 AS INTEGER)*1000000,'invalidate','undated'
        FROM meta WHERE ticket IS NOT NULL;
UPDATE meta SET ticket=NULL;
CREATE TRIGGER ticket_new BEFORE INSERT ON meta
    WHEN NEW.ticket IS NOT NULL AND (NEW.ticket_no IS NULL OR NEW.ticket_wall_ns IS NULL
        OR NEW.ticket_elapsed_ns IS NULL OR NEW.ticket_clock IS NULL)
    BEGIN SELECT RAISE(ABORT,'a ticket needs its time of issue'); END;
CREATE TRIGGER ticket_changed BEFORE UPDATE ON meta
    WHEN NEW.ticket IS NOT NULL AND (NEW.ticket_no IS NULL OR NEW.ticket_wall_ns IS NULL
        OR NEW.ticket_elapsed_ns IS NULL OR NEW.ticket_clock IS NULL)
    BEGIN SELECT RAISE(ABORT,'a ticket needs its time of issue'); END;
CREATE TRIGGER bootstrap_audit_kept BEFORE DELETE ON bootstrap_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
CREATE TRIGGER bootstrap_audit_unchanged BEFORE UPDATE ON bootstrap_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
PRAGMA user_version=8;
"#;

/// The rules on `grants`: what [`RULES_7`] says, a new policy revision with each change,
/// no change in place, and log metadata for service accounts of the tenant only. A later
/// upgrade that replaces the table must run this again, and must drop and recreate
/// `reader_new` of [`UPGRADE_11`] around it, which reads the table.
const GRANT_RULES: &str = r#"
CREATE TRIGGER policy_grant_new AFTER INSERT ON grants WHEN NEW.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_grant_gone AFTER DELETE ON grants WHEN OLD.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=OLD.tenant_id;
        UPDATE agent_tasks SET ended_ns=CAST(unixepoch('subsec')*1000 AS INTEGER)*1000000,
                ended_reason='withdrawn'
            WHERE ended_ns IS NULL AND tenant_id=OLD.tenant_id
                AND ((agent_id=OLD.principal_id AND OLD.action='read')
                    OR (delegator_id=OLD.principal_id AND OLD.action IN ('read','delegate')));
    END;
CREATE TRIGGER grants_immutable BEFORE UPDATE ON grants
    BEGIN SELECT RAISE(ABORT,'grants are added or removed, not changed'); END;
CREATE TRIGGER grant_log_metadata BEFORE INSERT ON grants
    WHEN NEW.action='read' AND NEW.resource='log_metadata' AND NOT EXISTS(
        SELECT 1 FROM principals WHERE id=NEW.principal_id AND tenant_id=NEW.tenant_id
            AND kind='service_account')
    BEGIN SELECT RAISE(ABORT,'only a service account of the tenant reads log metadata'); END;
"#;

/// Format 8 to 9: `grants` can also store the rights to list and disable agents and to
/// disable service accounts, by the same kind of rebuild as before, and disabling is
/// recorded. No row changes and nobody gains a right: that takes the local operator, for
/// each right and tenant, e.g. [`Authority::allow_agent_disable`]. [`UPGRADE_10`] must
/// follow.
///
/// Older binaries do not check a service account again before they release a status, and
/// are stopped.
const UPGRADE_9: &str = r#"
CREATE TABLE upgrade_sequence AS SELECT name,seq FROM sqlite_sequence WHERE name='grants';
CREATE TABLE grants_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER REFERENCES tenants(id),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
        'create:tenants','issue:credentials','revoke:credentials',
        'discover:tenant','discover:service_accounts','change:grants',
        'create:agents','delegate:status','revoke:tasks',
        'discover:agents','disable:agents','disable:service_accounts')),
    CHECK((tenant_id IS NULL) = (resource='tenants'))
);
INSERT INTO grants_new SELECT id,principal_id,tenant_id,action,resource FROM grants;
DROP TABLE grants;
ALTER TABLE grants_new RENAME TO grants;
CREATE UNIQUE INDEX grants_binding
    ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
DELETE FROM sqlite_sequence WHERE name='grants';
INSERT INTO sqlite_sequence(name,seq) SELECT name,seq FROM upgrade_sequence;
DROP TABLE upgrade_sequence;

CREATE TABLE principal_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ns INTEGER NOT NULL,
    event TEXT NOT NULL CHECK(event='disable'),
    actor_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER NOT NULL REFERENCES tenants(id),
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    policy_revision INTEGER NOT NULL
);
CREATE TRIGGER principal_audit_kept BEFORE DELETE ON principal_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
CREATE TRIGGER principal_audit_unchanged BEFORE UPDATE ON principal_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
PRAGMA user_version=9;
"#;

/// Format 9 to 10: members, i.e. humans other than the first owner, each in one tenant.
/// `grants` can also store the right to manage them, by the same kind of rebuild. No row
/// changes and nobody gains a right: that takes [`Authority::allow_member_management`].
/// [`UPGRADE_11`] must follow.
///
/// A member is a principal of kind `human`, with everything else here: its key allows one
/// membership, tenant and name never change, and only the digest of its token is stored.
/// Revoking removes that and is final, so the name stays taken and nothing brings the
/// access back. Rules in the database see to it, whoever makes the change.
///
/// Older binaries know no members and are stopped.
const UPGRADE_10: &str = r#"
CREATE TABLE upgrade_sequence AS SELECT name,seq FROM sqlite_sequence WHERE name='grants';
CREATE TABLE grants_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER REFERENCES tenants(id),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
        'create:tenants','issue:credentials','revoke:credentials',
        'discover:tenant','discover:service_accounts','change:grants',
        'create:agents','delegate:status','revoke:tasks',
        'discover:agents','disable:agents','disable:service_accounts',
        'manage:members')),
    CHECK((tenant_id IS NULL) = (resource='tenants'))
);
INSERT INTO grants_new SELECT id,principal_id,tenant_id,action,resource FROM grants;
DROP TABLE grants;
ALTER TABLE grants_new RENAME TO grants;
CREATE UNIQUE INDEX grants_binding
    ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
DELETE FROM sqlite_sequence WHERE name='grants';
INSERT INTO sqlite_sequence(name,seq) SELECT name,seq FROM upgrade_sequence;
DROP TABLE upgrade_sequence;

CREATE TABLE members (
    principal_id INTEGER PRIMARY KEY REFERENCES principals(id),
    tenant_id INTEGER NOT NULL REFERENCES tenants(id),
    name TEXT NOT NULL,
    digest BLOB UNIQUE,
    revoked_ns INTEGER,
    UNIQUE(tenant_id, name),
    CHECK((digest IS NULL) = (revoked_ns IS NOT NULL))
);
CREATE TRIGGER member_human BEFORE INSERT ON members
    WHEN NOT EXISTS(SELECT 1 FROM principals
        WHERE id=NEW.principal_id AND kind='human' AND first_owner=0)
    BEGIN SELECT RAISE(ABORT,'a member is a human other than the first owner'); END;
CREATE TRIGGER member_unchanged BEFORE UPDATE ON members
    WHEN OLD.revoked_ns IS NOT NULL OR (NEW.principal_id,NEW.tenant_id,NEW.name)
        IS NOT (OLD.principal_id,OLD.tenant_id,OLD.name)
    BEGIN SELECT RAISE(ABORT,'a membership can only be ended, once'); END;
CREATE TRIGGER member_kept BEFORE DELETE ON members
    BEGIN SELECT RAISE(ABORT,'a membership can only be ended, once'); END;
CREATE TRIGGER policy_member_new AFTER INSERT ON members
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TRIGGER policy_member AFTER UPDATE ON members
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
CREATE TABLE member_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ns INTEGER NOT NULL,
    event TEXT NOT NULL CHECK(event IN ('create','replace_token','revoke')),
    actor_id INTEGER NOT NULL REFERENCES principals(id),
    member_id INTEGER NOT NULL REFERENCES members(principal_id),
    policy_revision INTEGER NOT NULL
);
CREATE TRIGGER member_audit_kept BEFORE DELETE ON member_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
CREATE TRIGGER member_audit_unchanged BEFORE UPDATE ON member_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
PRAGMA user_version=10;
"#;

/// Format 10 to 11: credentials that read log metadata. `grants` can also store that right
/// and the one to give it, by the same kind of rebuild. No row changes and nobody gains a
/// right: that takes [`Authority::allow_log_metadata_reads`] and then the owner.
/// [`GRANT_RULES`] must follow.
///
/// Such a credential names the one grant it was issued for. The key of a grant is never
/// given twice, so once that grant is withdrawn the credential is over, whatever is
/// granted later. It can send nothing, and its scope never changes.
///
/// Older binaries would let it read status, and are stopped.
const UPGRADE_11: &str = r#"
CREATE TABLE upgrade_sequence AS SELECT name,seq FROM sqlite_sequence WHERE name='grants';
CREATE TABLE grants_new (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    principal_id INTEGER NOT NULL REFERENCES principals(id),
    tenant_id INTEGER REFERENCES tenants(id),
    action TEXT NOT NULL,
    resource TEXT NOT NULL,
    CHECK(action||':'||resource IN ('ingest:logs','ingest:spans','read:status',
        'create:tenants','issue:credentials','revoke:credentials',
        'discover:tenant','discover:service_accounts','change:grants',
        'create:agents','delegate:status','revoke:tasks',
        'discover:agents','disable:agents','disable:service_accounts',
        'manage:members',
        'read:log_metadata','grant:log_metadata')),
    CHECK((tenant_id IS NULL) = (resource='tenants'))
);
INSERT INTO grants_new SELECT id,principal_id,tenant_id,action,resource FROM grants;
DROP TABLE grants;
ALTER TABLE grants_new RENAME TO grants;
CREATE UNIQUE INDEX grants_binding
    ON grants(principal_id, COALESCE(tenant_id,0), action, resource);
DELETE FROM sqlite_sequence WHERE name='grants';
INSERT INTO sqlite_sequence(name,seq) SELECT name,seq FROM upgrade_sequence;
DROP TABLE upgrade_sequence;

ALTER TABLE credentials ADD COLUMN log_metadata_grant INTEGER
    CHECK(log_metadata_grant IS NULL OR (ingest_logs=0 AND ingest_spans=0));
CREATE TRIGGER reader_new BEFORE INSERT ON credentials
    WHEN NEW.log_metadata_grant IS NOT NULL AND NOT EXISTS(
        SELECT 1 FROM grants WHERE id=NEW.log_metadata_grant
            AND principal_id=NEW.principal_id AND tenant_id=NEW.tenant_id
            AND action='read' AND resource='log_metadata')
    BEGIN SELECT RAISE(ABORT,'a reader needs the grant it is issued for'); END;
CREATE TRIGGER reader_unchanged BEFORE UPDATE ON credentials
    WHEN NEW.log_metadata_grant IS NOT OLD.log_metadata_grant
    BEGIN SELECT RAISE(ABORT,'the scope of a credential does not change'); END;
CREATE TABLE reader_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    at_ns INTEGER NOT NULL,
    event TEXT NOT NULL CHECK(event IN ('issue','rotate','revoke')),
    actor_id INTEGER NOT NULL REFERENCES principals(id),
    credential_id INTEGER NOT NULL REFERENCES credentials(id),
    original_id INTEGER REFERENCES credentials(id),
    policy_revision INTEGER NOT NULL,
    CHECK((original_id IS NOT NULL) = (event='rotate'))
);
CREATE TRIGGER reader_audit_kept BEFORE DELETE ON reader_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
CREATE TRIGGER reader_audit_unchanged BEFORE UPDATE ON reader_audit
    BEGIN SELECT RAISE(ABORT,'audit records are only added'); END;
PRAGMA user_version=11;
"#;

/// End every task, for `reason`. Every upgrade from format 7 on starts with this, so
/// that no later step has to carry a live task, or what it rests on, across a change of
/// tables. No server is running then, and a task lasts minutes.
fn end_tasks(tx: &Transaction<'_>, reason: &str) -> Result<()> {
    tx.execute(
        "UPDATE agent_tasks
         SET ended_ns=CAST(unixepoch('subsec')*1000 AS INTEGER)*1000000, ended_reason=?1
         WHERE ended_ns IS NULL",
        [reason],
    )?;
    Ok(())
}

fn format(db: &Connection) -> Result<i64> {
    Ok(db.query_row("PRAGMA user_version", [], |r| r.get(0))?)
}

/// Bring the authority to [`FORMAT`] inside the caller's transaction.
fn upgrade(tx: &Transaction<'_>) -> Result<()> {
    let from = format(tx)?;
    if !(0..=FORMAT).contains(&from) {
        return Err(Error::Internal);
    }
    if from < 1 {
        tx.execute_batch(UPGRADE_1)?;
    }
    if from < 2 {
        tx.execute_batch(BACKFILL)?;
        tx.execute_batch(UPGRADE_2)?;
        tx.execute_batch(OWNER_GRANTS)?;
    }
    if from < 3 {
        tx.execute_batch(UPGRADE_3)?;
        tx.execute_batch(DISCOVERY_GRANTS)?;
    }
    if from < 5 {
        tx.execute_batch(UPGRADE_5)?;
    }
    if from < 7 {
        tx.execute_batch(UPGRADE_7)?;
        tx.execute_batch(RULES_7)?;
    } else if from < FORMAT {
        end_tasks(tx, "upgrade")?;
    }
    if from < 8 {
        tx.execute_batch(UPGRADE_8)?;
    }
    if from < 9 {
        tx.execute_batch(UPGRADE_9)?;
    }
    if from < 10 {
        tx.execute_batch(UPGRADE_10)?;
    }
    if from < 11 {
        tx.execute_batch(UPGRADE_11)?;
        tx.execute_batch(GRANT_RULES)?;
    }
    Ok(())
}

/// Take the lock that every server holds while it uses `dir`.
pub fn lock_server(dir: &Path) -> Result<File> {
    let lock = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(dir.join("server.lock"))?;
    lock.try_lock().map_err(|_| Error::Internal)?;
    Ok(lock)
}

/// Exists in the state directory while restored log readers may not all be invalidated.
const READERS_PENDING: &str = "log-readers.pending";

/// Refuse to serve after [`Authority::invalidate_restored_log_readers`] was started and
/// did not finish. A server calls this holding [`lock_server`].
pub(crate) fn check_readers_invalidated(dir: &Path) -> Result<()> {
    if present(&dir.join(READERS_PENDING))? {
        eprintln!("observe: invalidate-log-readers did not finish; run it again before serve");
        return Err(Error::Conflict);
    }
    Ok(())
}

pub struct Authority {
    db: Mutex<Connection>,
    /// When each task issued by this process ends, on the [`elapsed`] clock. A task
    /// that is not here cannot be used, because nothing else bounds its lifetime if
    /// the wall clock is set back.
    deadlines: Mutex<HashMap<i64, Duration>>,
    /// Replaces both clocks in unit tests.
    #[cfg(test)]
    test_now: Mutex<Option<Result<Now>>>,
    /// Replaces [`domain`] in unit tests.
    #[cfg(test)]
    test_domain: Mutex<Option<Result<&'static str>>>,
}

/// One reading of both clocks. A task or ticket needs both to be before its end.
#[derive(Clone, Copy)]
struct Now {
    wall_ns: i64,
    elapsed: Duration,
}

/// How long a bootstrap ticket may be used (owner decision, 2026-12-27).
const TICKET_LIFETIME: Duration = Duration::from_secs(15 * 60);

/// When a pending ticket was issued, and where [`Now::elapsed`] was read then.
struct Issued {
    no: i64,
    wall_ns: i64,
    elapsed_ns: i64,
    domain: String,
}

enum TicketState {
    Usable,
    /// The wall clock is before the issue, so it is wrong, but may be put right.
    NotYet,
    /// Over for good, for this reason.
    Over(&'static str),
}

impl Issued {
    fn state(&self, now: Now, domain: &str) -> Result<TicketState> {
        // After a reboot or in another time namespace nobody can tell how long ago the
        // issue was, and in the same one time does not run backwards.
        let issued = u64::try_from(self.elapsed_ns).map_err(|_| Error::Internal)?;
        let passed = match now.elapsed.checked_sub(Duration::from_nanos(issued)) {
            Some(passed) if domain == self.domain => passed,
            _ => return Ok(TicketState::Over("clock")),
        };
        let lifetime = TICKET_LIFETIME.as_nanos() as i64;
        let end = self.wall_ns.checked_add(lifetime).ok_or(Error::Internal)?;
        Ok(if passed >= TICKET_LIFETIME || now.wall_ns >= end {
            TicketState::Over("lifetime")
        } else if now.wall_ns < self.wall_ns {
            TicketState::NotYet
        } else {
            TicketState::Usable
        })
    }
}

/// Record what happened to a ticket or the owner. The caller's transaction covers
/// both. There is no actor: whoever holds the operator's account or the ticket.
fn record_bootstrap(
    db: &Connection,
    at_ns: i64,
    event: &str,
    ticket: Option<i64>,
    reason: Option<&str>,
) -> Result<()> {
    db.execute(
        "INSERT INTO bootstrap_audit(at_ns,event,ticket_no,reason) VALUES(?1,?2,?3,?4)",
        params![at_ns, event, ticket, reason],
    )?;
    Ok(())
}

/// Lock wait on the serving path.
const SERVE_WAIT: Duration = Duration::from_millis(100);
/// Lock wait for the operator commands (`init`, `recover-owner`).
const OPERATOR_WAIT: Duration = Duration::from_millis(2000);

/// A new ticket in a private temporary file, removed unless published.
struct Ticket {
    token: String,
    tmp: PathBuf,
}

impl Ticket {
    fn write(dir: &Path) -> Result<Self> {
        let ticket = Self {
            token: random_hex::<32>()?,
            tmp: dir.join(format!(".ticket-{}", random_hex::<16>()?)),
        };
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&ticket.tmp)?;
        writeln!(file, "{}", ticket.token)?;
        file.sync_all()?;
        Ok(ticket)
    }

    /// Durably replace `bootstrap.token` with this ticket.
    fn publish(&self, dir: &Path) -> Result<()> {
        fs::rename(&self.tmp, dir.join("bootstrap.token"))?;
        File::open(dir)?.sync_all()?;
        Ok(())
    }
}

impl Drop for Ticket {
    fn drop(&mut self) {
        // Already gone once published.
        let _ = fs::remove_file(&self.tmp);
    }
}

/// Take the exclusive lock within [`OPERATOR_WAIT`] without ever holding up the
/// live server. SQLite's own busy wait would block every new reader while it
/// waits for an existing one, so each attempt is immediate and a failed one
/// releases everything. Once this returns, COMMIT has no reader left to wait for.
fn begin_exclusive(db: &Connection) -> Result<Transaction<'_>> {
    db.busy_timeout(Duration::ZERO)?;
    let deadline = Instant::now() + OPERATOR_WAIT;
    loop {
        match Transaction::new_unchecked(db, TransactionBehavior::Exclusive) {
            Ok(tx) => {
                db.busy_timeout(SERVE_WAIT)?;
                return Ok(tx);
            }
            Err(e)
                if e.sqlite_error_code() == Some(ErrorCode::DatabaseBusy)
                    && Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => {
                db.busy_timeout(SERVE_WAIT)?;
                return Err(Error::Internal);
            }
        }
    }
}

/// A private file/directory must be owned by the current uid and carry no
/// group/other permission bits; a file must have a single link.
pub(crate) fn check_private(path: &Path, directory: bool) -> Result<()> {
    let m = fs::symlink_metadata(path).map_err(|_| Error::Internal)?;
    // SAFETY: geteuid takes no arguments and has no failure mode.
    if m.uid() != unsafe { libc::geteuid() }
        || m.mode() & 0o077 != 0
        || (directory && !m.is_dir())
        || (!directory && (!m.is_file() || m.nlink() != 1))
    {
        return Err(Error::Internal);
    }
    Ok(())
}

/// True if `path` exists; any doubt (e.g. an I/O error) is an error.
fn present(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(Error::Internal),
    }
}

/// The current time, or an error if the clock cannot be right.
fn clock() -> Result<i64> {
    match now_ns() {
        now if now > 0 => Ok(now),
        _ => Err(Error::Internal),
    }
}

/// An authority that cannot be used now is a retryable refusal.
fn retryable(e: Error) -> Error {
    match e {
        Error::Internal => Error::Unavailable,
        e => e,
    }
}

impl Authority {
    /// Open the authority in `dir`, creating it first when `initialize` is set.
    /// Refuses to create one beside existing ingest logs: they are keyed by
    /// tenant ids the lost authority assigned, which a new one would reuse.
    pub fn open(dir: &Path, initialize: bool) -> Result<Self> {
        if !dir.is_absolute() {
            return Err(Error::Internal);
        }
        if initialize {
            match DirBuilder::new().mode(0o700).create(dir) {
                // Make the new directory entry itself durable.
                Ok(()) => File::open(dir.parent().ok_or(Error::Internal)?)?.sync_all()?,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(_) => return Err(Error::Internal),
            }
        }
        check_private(dir, true)?;
        let path = dir.join("authority.sqlite");
        if initialize {
            // Logs first: they only appear after an authority exists, so a
            // concurrent init + serve cannot look like a lost authority.
            let logs = present(&dir.join("logs.sqlite"))? || present(&dir.join("spans.sqlite"))?;
            if logs && !present(&path)? {
                return Err(Error::Internal);
            }
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(_) => (),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(_) => return Err(Error::Internal),
            }
        }
        check_private(&path, false)?;
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(|_| Error::Internal)?;
        db.busy_timeout(if initialize {
            OPERATOR_WAIT
        } else {
            SERVE_WAIT
        })
        .map_err(|_| Error::Internal)?;
        db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")
            .map_err(|_| Error::Internal)?;
        Ok(Self {
            db: Mutex::new(db),
            deadlines: Mutex::default(),
            #[cfg(test)]
            test_now: Mutex::default(),
            #[cfg(test)]
            test_domain: Mutex::default(),
        })
    }

    fn db(&self) -> Result<MutexGuard<'_, Connection>> {
        self.db.lock().map_err(|_| Error::Internal)
    }

    fn now(&self) -> Result<Now> {
        #[cfg(test)]
        if let Some(now) = *self.test_now.lock().unwrap() {
            return now;
        }
        Ok(Now {
            wall_ns: clock()?,
            elapsed: elapsed()?,
        })
    }

    fn domain(&self) -> Result<String> {
        #[cfg(test)]
        if let Some(name) = *self.test_domain.lock().unwrap() {
            return name.map(str::to_owned);
        }
        domain()
    }

    /// Whether `task` was issued by this process and its lifetime has not passed.
    fn within_deadline(&self, task: i64, now: Now) -> Result<bool> {
        let deadlines = self.deadlines.lock().map_err(|_| Error::Internal)?;
        Ok(deadlines.get(&task).is_some_and(|end| now.elapsed < *end))
    }

    /// Create the schema and, on first provision, a bootstrap ticket whose
    /// raw token is published to a private file (`bootstrap.token`) before its
    /// hash is committed. `recover` re-publishes a fresh ticket for an
    /// already-provisioned authority (local owner recovery) and withdraws the
    /// current owner. If the lock cannot be taken in time, nothing changes; a
    /// later failure may leave an unusable ticket published, so re-run.
    ///
    /// A first provision is refused beside ingest logs that hold (or held)
    /// batches: an empty authority file is a lost authority, not a clean one.
    pub fn provision(&self, dir: &Path, recover: bool) -> Result<()> {
        let db = self.db()?;
        if recover {
            Self::upgrade_offline(&db, dir)?;
        }
        // Recovery runs beside a live server: do the slow file work before
        // locking, and lock before replacing the published ticket.
        let prepared = if recover {
            Some(Ticket::write(dir)?)
        } else {
            None
        };
        let tx = if recover {
            begin_exclusive(&db)?
        } else {
            Transaction::new_unchecked(&db, TransactionBehavior::Immediate)?
        };
        tx.execute_batch(SCHEMA).map_err(|_| Error::Internal)?;
        let exists: bool = tx
            .query_row("SELECT EXISTS(SELECT 1 FROM meta WHERE slot=1)", [], |r| {
                r.get(0)
            })
            .map_err(|_| Error::Internal)?;
        if exists && !recover {
            drop(tx);
            return Self::upgrade_offline(&db, dir);
        }
        upgrade(&tx)?;
        if !exists {
            if recover {
                return Err(Error::Internal);
            }
            for log in ["logs.sqlite", "spans.sqlite"] {
                if SqliteLog::ever_appended(&dir.join(log)).map_err(|_| Error::Internal)? {
                    return Err(Error::Internal);
                }
            }
        }

        let ticket = match prepared {
            Some(ticket) => ticket,
            None => Ticket::write(dir)?,
        };
        // Its time starts before anybody can read it.
        let (domain, now) = (self.domain()?, self.now()?);
        if recover {
            let pending: Option<i64> = tx.query_row(
                "SELECT (SELECT ticket_no FROM meta WHERE slot=1 AND ticket IS NOT NULL)",
                [],
                |r| r.get(0),
            )?;
            record_bootstrap(&tx, now.wall_ns, "recover", None, None)?;
            if pending.is_some() {
                record_bootstrap(&tx, now.wall_ns, "replace", pending, None)?;
            }
        }
        let no: i64 = tx.query_row(
            "SELECT COALESCE(max(ticket_no),0)+1 FROM bootstrap_audit",
            [],
            |r| r.get(0),
        )?;
        let elapsed_ns = i64::try_from(now.elapsed.as_nanos()).map_err(|_| Error::Internal)?;
        tx.execute(
            "INSERT INTO meta(slot,ticket,owner_digest,ticket_no,ticket_wall_ns,
                 ticket_elapsed_ns,ticket_clock) VALUES(1,?1,NULL,?2,?3,?4,?5)
             ON CONFLICT(slot) DO UPDATE SET ticket=excluded.ticket,owner_digest=NULL,
                 ticket_no=excluded.ticket_no,ticket_wall_ns=excluded.ticket_wall_ns,
                 ticket_elapsed_ns=excluded.ticket_elapsed_ns,
                 ticket_clock=excluded.ticket_clock",
            params![
                Key::from_secret(ticket.token.as_bytes()).0.as_slice(),
                no,
                now.wall_ns,
                elapsed_ns,
                domain
            ],
        )?;
        record_bootstrap(&tx, now.wall_ns, "issue", Some(no), None)?;
        // Publish the private ticket before committing its hash.
        ticket.publish(dir)?;
        tx.commit().map_err(|_| Error::Internal)?;
        Ok(())
    }

    /// Upgrade an authority written by an older binary, or refuse one written by
    /// a newer. The caller must hold [`lock_server`]: an older server could not
    /// go on using the authority. A current one is only read.
    pub(crate) fn upgrade(&self) -> Result<()> {
        Self::upgrade_locked(&*self.db()?)
    }

    fn upgrade_locked(db: &Connection) -> Result<()> {
        if format(db)? == FORMAT {
            return Ok(());
        }
        let tx = begin_exclusive(db)?;
        upgrade(&tx)?;
        tx.commit()?;
        Ok(())
    }

    /// End the tasks that an earlier process issued: how much of their lifetime has
    /// passed is unknown, since the wall clock may have been set back. They count as
    /// expired. A server calls this before it accepts requests, holding
    /// [`lock_server`], and must not start if it fails.
    pub(crate) fn end_earlier_tasks(&self) -> Result<()> {
        let db = self.db()?;
        let live: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM agent_tasks WHERE ended_ns IS NULL)",
            [],
            |r| r.get(0),
        )?;
        if live {
            let tx = begin_exclusive(&db)?;
            end_tasks(&tx, "expired")?;
            tx.commit()?;
        }
        Ok(())
    }

    /// [`Self::upgrade`] for the operator commands: refused while a server is
    /// running, but waits for another command that is upgrading.
    fn upgrade_offline(db: &Connection, dir: &Path) -> Result<()> {
        let deadline = Instant::now() + OPERATOR_WAIT;
        while format(db)? < FORMAT {
            match lock_server(dir) {
                Ok(_lock) => return Self::upgrade_locked(db),
                Err(e) if Instant::now() >= deadline => return Err(e),
                Err(_) => std::thread::sleep(Duration::from_millis(10)),
            }
        }
        Self::upgrade_locked(db)
    }

    /// Local operator opt-in: let the owner see and change grants in the existing
    /// tenant with public id `tenant`. False if it already may. Whoever can open the
    /// private state directory may do this, as with owner recovery, and it works
    /// beside a live server. Refused while the owner is disabled or not created.
    pub fn allow_grant_changes(&self, dir: &Path, tenant: &str) -> Result<bool> {
        self.allow(dir, tenant, &[Permission::ChangeGrants])
    }

    /// Local operator opt-in, like [`Self::allow_grant_changes`]: let the owner create
    /// agents in this tenant and delegate reading its status to them. Reading status
    /// is part of it because nobody can delegate what they do not hold; the owner
    /// token still cannot read status itself. False if the owner already may.
    pub fn allow_agent_tasks(&self, dir: &Path, tenant: &str) -> Result<bool> {
        self.allow(
            dir,
            tenant,
            &[
                Permission::CreateAgent,
                Permission::DelegateStatus,
                Permission::ReadStatus,
            ],
        )
    }

    /// Local operator opt-in, like [`Self::allow_grant_changes`]: let the owner list this
    /// tenant's agents.
    pub fn allow_agent_discovery(&self, dir: &Path, tenant: &str) -> Result<bool> {
        self.allow(dir, tenant, &[Permission::DiscoverAgents])
    }

    /// Local operator opt-in, like [`Self::allow_grant_changes`]: let the owner disable
    /// this tenant's agents for good.
    pub fn allow_agent_disable(&self, dir: &Path, tenant: &str) -> Result<bool> {
        self.allow(dir, tenant, &[Permission::DisableAgents])
    }

    /// Local operator opt-in, like [`Self::allow_grant_changes`]: let the owner disable
    /// this tenant's service accounts for good.
    pub fn allow_service_account_disable(&self, dir: &Path, tenant: &str) -> Result<bool> {
        self.allow(dir, tenant, &[Permission::DisableServiceAccounts])
    }

    /// Local operator opt-in, like [`Self::allow_grant_changes`]: let the owner manage this
    /// tenant's members. That includes receiving each member's token, so the owner can act
    /// as any of them, within what it grants them.
    pub fn allow_member_management(&self, dir: &Path, tenant: &str) -> Result<bool> {
        self.allow(dir, tenant, &[Permission::ManageMembers])
    }

    /// Local operator opt-in, like [`Self::allow_grant_changes`]: let the owner give this
    /// tenant's service accounts the right to read log metadata and issue credentials for
    /// it. The owner receives their tokens, so it can read as any of them. It still needs
    /// its rights to change grants and to issue credentials.
    pub fn allow_log_metadata_reads(&self, dir: &Path, tenant: &str) -> Result<bool> {
        self.allow(dir, tenant, &[Permission::GrantLogMetadata])
    }

    /// Local operator step after restoring an older authority, before serving it: end
    /// every credential for log metadata in it that is not revoked, and return how many
    /// that were, including those of disabled accounts. Reading again takes a new one from
    /// [`Self::issue_log_reader`].
    ///
    /// Each such credential is bound to one grant. That grant is replaced by an equal one,
    /// recorded as removed and added by the operator, so the service account keeps the
    /// right and no old credential fits it. Nothing else changes but the revision of the
    /// tenants concerned. Repeating it changes nothing until a reader is issued, which it
    /// would then end as well: a restored one cannot be told from a new one.
    ///
    /// Refused while a server is running. The credentials are ended all or none, and while
    /// [`READERS_PENDING`] exists no server starts ([`check_readers_invalidated`]). An error
    /// does not say that it exists: it may not have been created, or be removed already with
    /// only the last sync failed. So after any error, do not serve but repeat this.
    pub fn invalidate_restored_log_readers(&self, dir: &Path) -> Result<i64> {
        let _lock = lock_server(dir)?;
        let pending = dir.join(READERS_PENDING);
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(&pending)?
            .sync_all()?;
        File::open(dir)?.sync_all()?;

        let db = self.db()?;
        let tx = begin_exclusive(&db)?;
        upgrade(&tx)?;
        let bound: Vec<(i64, i64, i64)> = tx
            .prepare(
                "SELECT g.principal_id, g.tenant_id, count(*)
                 FROM grants g JOIN credentials c ON c.log_metadata_grant=g.id
                 WHERE c.revoked_ns IS NULL GROUP BY g.id ORDER BY g.id",
            )?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?;
        let mut ended = 0;
        for (principal, tenant, readers) in bound {
            let right = Permission::ReadLogMetadata;
            if !Self::withdraw(&tx, By::Operator, principal, tenant, right)?
                || !Self::grant(&tx, By::Operator, principal, tenant, right)?
            {
                return Err(Error::Internal);
            }
            ended += readers;
        }
        tx.commit()?;

        // SQLite commits by deleting its journal and does not sync that. Were the file
        // below gone after a power loss but the journal back, a server would start on the
        // old credentials.
        File::open(dir)?.sync_all()?;
        fs::remove_file(&pending)?;
        File::open(dir)?.sync_all()?;
        Ok(ended)
    }

    /// Give the active owner `permissions` in one tenant, as the local operator. True
    /// if any was missing.
    fn allow(&self, dir: &Path, tenant: &str, permissions: &[Permission]) -> Result<bool> {
        let db = self.db()?;
        Self::upgrade_offline(&db, dir)?;
        let tx = begin_exclusive(&db)?;
        // Refuses an authority that a newer binary has upgraded in between.
        upgrade(&tx)?;
        let owner = tx
            .query_row(
                "SELECT id FROM principals WHERE first_owner=1 AND disabled_at IS NULL",
                [],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(Error::Denied)?;
        let tenant = tx
            .query_row("SELECT id FROM tenants WHERE public_id=?1", [tenant], |r| {
                r.get(0)
            })
            .optional()?
            .ok_or(Error::Missing)?;
        let mut added = false;
        for permission in permissions {
            added |= Self::grant(&tx, By::Operator, owner, tenant, *permission)?;
        }
        tx.commit()?;
        Ok(added)
    }

    /// Consume the bootstrap ticket and mint the owner credential. The first
    /// use also creates the owner principal; after recovery it is reused.
    ///
    /// One transaction decides whether the ticket may still be used, and consumes and
    /// records it. If its time is over, it ends for good. If that cannot be told now,
    /// nothing changes.
    pub fn bootstrap(&self, key: &Key) -> Result<Credential> {
        let token = random_hex::<32>()?;
        let mut db = self.db()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let issued = tx
            .query_row(
                "SELECT ticket_no,ticket_wall_ns,ticket_elapsed_ns,ticket_clock
                 FROM meta WHERE slot=1 AND ticket=?1",
                [key.0.as_slice()],
                |r| {
                    Ok(Issued {
                        no: r.get(0)?,
                        wall_ns: r.get(1)?,
                        elapsed_ns: r.get(2)?,
                        domain: r.get(3)?,
                    })
                },
            )
            .optional()?
            .ok_or(Error::Unauthenticated)?;
        let (domain, now) = (self.domain()?, self.now()?);
        let (event, reason, owner) = match issued.state(now, &domain)? {
            TicketState::Usable => {
                let digest = Key::from_secret(token.as_bytes()).0;
                ("redeem", None, Some(digest))
            }
            TicketState::NotYet => return Err(Error::Unauthenticated),
            TicketState::Over(reason) => ("expire", Some(reason), None),
        };
        tx.execute(
            "UPDATE meta SET ticket=NULL,ticket_no=NULL,ticket_wall_ns=NULL,
                 ticket_elapsed_ns=NULL,ticket_clock=NULL,owner_digest=?1 WHERE slot=1",
            [owner.as_ref().map(|digest| digest.as_slice())],
        )?;
        record_bootstrap(&tx, now.wall_ns, event, Some(issued.no), reason)?;
        if owner.is_none() {
            tx.commit()?;
            return Err(Error::Unauthenticated);
        }
        let created = tx.execute(
            "INSERT INTO principals(public_id,kind,name,first_owner) VALUES(?1,'human','owner',1)
             ON CONFLICT(first_owner) WHERE first_owner=1 DO NOTHING",
            [random_hex::<16>()?],
        )?;
        if created == 1 {
            tx.execute_batch(OWNER_GRANTS)?;
            tx.execute_batch(DISCOVERY_GRANTS)?;
        }
        let principal = tx.query_row(
            "SELECT public_id FROM principals WHERE first_owner=1",
            [],
            |r| r.get(0),
        )?;
        tx.commit()?;
        Ok(Credential {
            id: "owner".into(),
            token,
            principal,
        })
    }

    /// The principal behind an owner token, if it may act. This identifies the
    /// caller only: what it may do comes from its grants.
    fn manager(db: &Connection, key: &Key) -> Result<i64> {
        db.query_row(
            "SELECT p.id FROM meta m JOIN principals p ON p.first_owner=1
             WHERE m.owner_digest=?1 AND p.disabled_at IS NULL",
            [key.0.as_slice()],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Error::Denied)
    }

    fn granted(
        db: &Connection,
        principal: i64,
        tenant: Option<i64>,
        permission: Permission,
    ) -> Result<bool> {
        let (action, resource) = permission.parts();
        Ok(db.query_row(
            "SELECT EXISTS(SELECT 1 FROM grants WHERE principal_id=?1 AND tenant_id IS ?2
                AND action=?3 AND resource=?4)",
            params![principal, tenant, action, resource],
            |r| r.get(0),
        )?)
    }

    /// The tenant called `name`, if `principal` holds `permission` on it. A
    /// tenant it does not hold it on looks exactly like one that does not exist.
    fn managed_tenant(
        db: &Connection,
        principal: i64,
        name: &str,
        permission: Permission,
    ) -> Result<i64> {
        let tenant = db
            .query_row("SELECT id FROM tenants WHERE name=?1", [name], |r| r.get(0))
            .optional()?
            .ok_or(Error::Missing)?;
        if !Self::granted(db, principal, Some(tenant), permission)? {
            return Err(Error::Missing);
        }
        Ok(tenant)
    }

    /// Create a tenant and return its opaque public id.
    pub fn create_tenant(&self, key: &Key, spec: TenantConfig) -> Result<String> {
        let mut db = self.db()?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::Internal)?;
        let manager = Self::manager(&tx, key)?;
        if !Self::granted(&tx, manager, None, Permission::CreateTenant)? {
            return Err(Error::Denied);
        }
        if !name_ok(&spec.tenant) {
            return Err(Error::Invalid);
        }
        let id = random_hex::<16>()?;
        let changed = tx
            .execute(
                "INSERT INTO tenants(name,capture,policy_version,public_id) VALUES(?1,?2,1,?3)
                 ON CONFLICT(name) DO NOTHING",
                params![spec.tenant, spec.capture == Capture::Full, id],
            )
            .map_err(|_| Error::Internal)?;
        if changed == 0 {
            return Err(Error::Conflict);
        }
        // The creator manages the tenant through grants like any other.
        let tenant = tx.last_insert_rowid();
        for permission in [
            Permission::IssueCredential,
            Permission::RevokeCredential,
            Permission::DiscoverTenant,
            Permission::DiscoverServiceAccounts,
            Permission::ChangeGrants,
        ] {
            Self::grant(
                &tx,
                By::TenantCreation(manager),
                manager,
                tenant,
                permission,
            )?;
        }
        tx.commit().map_err(|_| Error::Internal)?;
        Ok(id)
    }

    /// The tenants after public id `after` that the caller may discover. Each
    /// call decides afresh; `after` is only a position and grants nothing.
    pub(crate) fn tenants(&self, key: &Key, after: &str) -> Result<Page<TenantEntry>> {
        self.read(|db| {
            let manager = Self::manager(db, key)?;
            let (action, resource) = Permission::DiscoverTenant.parts();
            let mut stmt = db.prepare(&format!(
                "SELECT t.public_id, t.name, t.policy_version FROM tenants t
                 WHERE t.public_id > ?1 AND {GRANTED_ON_T}
                 ORDER BY t.public_id LIMIT ?5"
            ))?;
            let rows = stmt.query_map(
                params![after, manager, action, resource, PAGE as i64 + 1],
                |r| {
                    Ok(TenantEntry {
                        id: r.get(0)?,
                        name: r.get(1)?,
                        policy_revision: r.get(2)?,
                    })
                },
            )?;
            Ok(Page::new(rows.collect::<rusqlite::Result<_>>()?, |t| &t.id))
        })
    }

    /// The principals of one kind after public id `after` of the tenant with public id
    /// `tenant`, and that tenant's policy revision. Like [`Self::managed_tenant`],
    /// a tenant without the grant looks exactly like one that does not exist.
    pub(crate) fn tenant_principals(
        &self,
        key: &Key,
        tenant: &str,
        kind: PrincipalKind,
        after: &str,
    ) -> Result<(i64, Page<PrincipalEntry>)> {
        self.read(|db| {
            let manager = Self::manager(db, key)?;
            let (tenant, revision) = Self::tenant_by_id(db, manager, tenant, kind.discover())?;
            let mut stmt = db.prepare(
                "SELECT public_id, name, disabled_at IS NOT NULL FROM principals
                 WHERE tenant_id=?1 AND kind=?4 AND public_id > ?2
                 ORDER BY public_id LIMIT ?3",
            )?;
            let rows =
                stmt.query_map(params![tenant, after, PAGE as i64 + 1, kind.name()], |r| {
                    Ok(PrincipalEntry {
                        id: r.get(0)?,
                        name: r.get(1)?,
                        state: if r.get(2)? { "disabled" } else { "active" },
                    })
                })?;
            let page = Page::new(rows.collect::<rusqlite::Result<_>>()?, |p| &p.id);
            Ok((revision, page))
        })
    }

    /// Numeric key and policy revision of the tenant with public id `id`, under
    /// the same rule as [`Self::managed_tenant`].
    fn tenant_by_id(
        db: &Connection,
        principal: i64,
        id: &str,
        permission: Permission,
    ) -> Result<(i64, i64)> {
        let (action, resource) = permission.parts();
        // One statement, so that hidden and missing also fail alike.
        db.query_row(
            &format!(
                "SELECT t.id, t.policy_version FROM tenants t
                 WHERE t.public_id=?1 AND {GRANTED_ON_T}"
            ),
            params![id, principal, action, resource],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?
        .ok_or(Error::Missing)
    }

    /// Create a service account in the tenant with public id `tenant`. It holds
    /// no grant and no credential, so it can do nothing yet. The right to issue
    /// credentials covers this: issuing one already creates its service account.
    pub(crate) fn create_service_account(
        &self,
        key: &Key,
        tenant: &str,
        spec: ServiceAccountConfig,
    ) -> Result<CreatedPrincipal> {
        self.write(|db| {
            let manager = Self::manager(db, key)?;
            if !name_ok(&spec.name) {
                return Err(Error::Invalid);
            }
            let (tenant, _) = Self::tenant_by_id(db, manager, tenant, Permission::IssueCredential)?;
            let id = random_hex::<16>()?;
            let created = db.execute(
                "INSERT INTO principals(public_id,kind,tenant_id,name)
                 VALUES(?1,'service_account',?2,?3) ON CONFLICT(tenant_id,kind,name) DO NOTHING",
                params![id, tenant, spec.name],
            )?;
            if created == 0 {
                return Err(Error::Conflict);
            }
            // The triggers cover a new principal only through its credential.
            let policy_revision = db.query_row(
                "UPDATE tenants SET policy_version=policy_version+1 WHERE id=?1
                 RETURNING policy_version",
                [tenant],
                |r| r.get(0),
            )?;
            Ok(CreatedPrincipal {
                account: PrincipalEntry {
                    id,
                    name: spec.name,
                    state: "active",
                },
                policy_revision,
            })
        })
    }

    /// Create an agent in the tenant with public id `tenant`. It gets `read:status`
    /// there, the only thing a task can use, and no credential: alone it can do
    /// nothing. The creator must hold that right too, so as to give nothing it lacks.
    pub(crate) fn create_agent(
        &self,
        key: &Key,
        tenant: &str,
        spec: AgentConfig,
    ) -> Result<CreatedPrincipal> {
        self.write(|db| {
            let manager = Self::manager(db, key)?;
            if !name_ok(&spec.name) {
                return Err(Error::Invalid);
            }
            Self::tenant_by_id(db, manager, tenant, Permission::ReadStatus)?;
            let (tenant, revision) =
                Self::tenant_by_id(db, manager, tenant, Permission::CreateAgent)?;
            if revision != spec.expected_revision {
                return Err(Error::Conflict);
            }
            let id = random_hex::<16>()?;
            let created = db.execute(
                "INSERT INTO principals(public_id,kind,tenant_id,name)
                 VALUES(?1,'agent',?2,?3) ON CONFLICT(tenant_id,kind,name) DO NOTHING",
                params![id, tenant, spec.name],
            )?;
            if created == 0 {
                return Err(Error::Conflict);
            }
            let agent = db.last_insert_rowid();
            // Also advances the revision, and is the record of the creation.
            let by = By::AgentCreation(manager);
            Self::grant(db, by, agent, tenant, Permission::ReadStatus)?;
            let policy_revision = db.query_row(
                "SELECT policy_version FROM tenants WHERE id=?1",
                [tenant],
                |r| r.get(0),
            )?;
            Ok(CreatedPrincipal {
                account: PrincipalEntry {
                    id,
                    name: spec.name,
                    state: "active",
                },
                policy_revision,
            })
        })
    }

    /// Delegate one task to the agent with public id `agent`: a new token that can
    /// read this tenant's status until it expires or is ended. Nothing extends it.
    /// The caller delegates its own right, so it must hold that one as well.
    pub(crate) fn issue_task(
        &self,
        key: &Key,
        tenant: &str,
        agent: &str,
        spec: TaskConfig,
    ) -> Result<IssuedTask> {
        let (id, end, issued) = self.write(|db| {
            let manager = Self::manager(db, key)?;
            if !name_ok(&spec.task) || !(1..=MAX_LIFETIME).contains(&spec.lifetime_seconds) {
                return Err(Error::Invalid);
            }
            Self::tenant_by_id(db, manager, tenant, Permission::ReadStatus)?;
            let (tenant, revision) =
                Self::tenant_by_id(db, manager, tenant, Permission::DelegateStatus)?;
            let (agent_id, disabled): (i64, bool) = db
                .query_row(
                    "SELECT id, disabled_at IS NOT NULL FROM principals
                     WHERE public_id=?1 AND tenant_id=?2 AND kind='agent'",
                    params![agent, tenant],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?
                .ok_or(Error::Missing)?;
            if disabled
                || revision != spec.expected_revision
                || !Self::granted(db, agent_id, Some(tenant), Permission::ReadStatus)?
            {
                return Err(Error::Conflict);
            }
            let now = self.now()?;
            let issued_ms = now.wall_ns / 1_000_000;
            let expires_at_ms = issued_ms + spec.lifetime_seconds * 1000;
            let id = random_hex::<16>()?;
            let token = random_hex::<32>()?;
            // Recorded by a trigger.
            db.execute(
                "INSERT INTO agent_tasks(public_id,digest,tenant_id,agent_id,delegator_id,task,
                     scope,issued_ns,expires_ns)
                 VALUES(?1,?2,?3,?4,?5,?6,'read:status',?7,?8)",
                params![
                    id,
                    Key::from_secret(token.as_bytes()).0.as_slice(),
                    tenant,
                    agent_id,
                    manager,
                    spec.task,
                    issued_ms * 1_000_000,
                    expires_at_ms * 1_000_000
                ],
            )?;
            let issued = IssuedTask {
                id,
                token,
                agent: agent.to_owned(),
                task: spec.task,
                scope: "read_status",
                expires_at_ms,
            };
            let lifetime = Duration::from_secs(spec.lifetime_seconds as u64);
            Ok((db.last_insert_rowid(), now.elapsed + lifetime, issued))
        })?;
        // After the commit: if that failed in doubt, the task stays unusable. A task
        // whose end has passed may be forgotten, which refuses it too.
        let mut deadlines = self.deadlines.lock().map_err(|_| Error::Unavailable)?;
        let now = self.now().map_err(retryable)?.elapsed;
        deadlines.retain(|_, end| now < *end);
        deadlines.insert(id, end);
        Ok(issued)
    }

    /// End a task for good. Whoever delegated it may, whatever rights they have lost
    /// since; anyone else needs `revoke:tasks` on its tenant. Ending it again changes
    /// nothing.
    pub(crate) fn revoke_task(&self, key: &Key, tenant: &str, task: &str) -> Result<()> {
        self.write(|db| {
            let manager = Self::manager(db, key)?;
            let (id, tenant, delegator): (i64, i64, i64) = db
                .query_row(
                    "SELECT k.id, k.tenant_id, k.delegator_id
                     FROM agent_tasks k JOIN tenants t ON t.id=k.tenant_id
                     WHERE t.public_id=?1 AND k.public_id=?2",
                    params![tenant, task],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?
                .ok_or(Error::Missing)?;
            if delegator != manager
                && !Self::granted(db, manager, Some(tenant), Permission::RevokeTask)?
            {
                return Err(Error::Missing);
            }
            db.execute(
                "UPDATE agent_tasks SET ended_ns=?2, ended_reason='revoked', ended_by=?3
                 WHERE id=?1 AND ended_ns IS NULL",
                params![id, now_ns(), manager],
            )?;
            Ok(())
        })
    }

    /// Decide whether `key` may read a tenant's status, and which one: as the credential of
    /// a service account, the token of a member, or an agent's task. The use of a task is recorded in
    /// the transaction that decides it, or refused.
    pub(crate) fn status_access(&self, key: &Key) -> Result<StatusAccess> {
        match self.bearer_status(key) {
            Ok(tenant_id) => Ok(StatusAccess {
                tenant_id,
                basis: StatusBasis::Bearer(key.clone()),
            }),
            Err(Error::Unauthenticated) => self.use_task(key),
            Err(e) => Err(e),
        }
    }

    /// The tenant whose status a service account or member may read with `key`.
    fn bearer_status(&self, key: &Key) -> Result<u64> {
        match self.authorize_status(key) {
            Ok(grant) => Ok(grant.tenant_id),
            Err(Error::Unauthenticated) => self.decide_member(key, Permission::ReadStatus),
            Err(e) => Err(e),
        }
    }

    /// [`Self::decide`] for a member, on its own tenant, which is returned.
    fn decide_member(&self, key: &Key, permission: Permission) -> Result<u64> {
        let (tenant, allowed) = self
            .read(|db| {
                Ok(db
                    .query_row(
                        &format!(
                            "SELECT t.id, {} FROM {ACTIVE_MEMBER} WHERE m.digest=?1",
                            permission.held_sql()
                        ),
                        [key.0.as_slice()],
                        |r| Ok((r.get::<_, i64>(0)?, r.get::<_, bool>(1)?)),
                    )
                    .optional()?)
            })?
            .ok_or(Error::Unauthenticated)?;
        if !allowed {
            return Err(Error::Denied);
        }
        Ok(tenant as u64)
    }

    fn use_task(&self, key: &Key) -> Result<StatusAccess> {
        let live = |db: &Connection| {
            Ok(db
                .query_row(
                    "SELECT id, expires_ns FROM agent_tasks WHERE digest=?1 AND ended_ns IS NULL",
                    [key.0.as_slice()],
                    |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
                )
                .optional()?)
        };
        // An unknown token takes no write lock.
        self.read(live)?.ok_or(Error::Unauthenticated)?;
        let access = self.write(|db| {
            let Some((task, expires)) = live(db)? else {
                return Ok(None);
            };
            let time = self.now()?;
            let now = time.wall_ns;
            if self.expired(task, expires, time)? {
                Self::end_expired(db, task, now)?;
                return Ok(None);
            }
            let Some(tenant) = Self::active_task(db, task, now)? else {
                return Ok(None);
            };
            let recorded = db.execute(
                "INSERT INTO task_audit(at_ns,event,task_id,actor_id,policy_revision)
                 SELECT ?2,'read_status',k.id,k.agent_id,t.policy_version
                 FROM agent_tasks k JOIN tenants t ON t.id=k.tenant_id WHERE k.id=?1",
                params![task, now],
            )?;
            if recorded != 1 {
                return Err(Error::Internal);
            }
            Ok(Some(StatusAccess {
                tenant_id: tenant as u64,
                basis: StatusBasis::Task(task),
            }))
        })?;
        access.ok_or(Error::Unauthenticated)
    }

    /// Decide again before a result is released: meanwhile the service account may have
    /// been disabled or its credential revoked, the member revoked or its token replaced,
    /// the grant of either withdrawn, or a task may have ended or expired. An expiry seen here ends the task as at a use, so that no
    /// clock set back afterwards revives it.
    pub(crate) fn recheck_status(&self, access: &StatusAccess) -> Result<()> {
        let task = match &access.basis {
            StatusBasis::Bearer(key) => return self.bearer_status(key).map(drop),
            StatusBasis::Task(task) => *task,
        };
        // Only an expiry takes the write lock.
        let (active, expired) = self.read(|db| {
            let now = self.now()?;
            let expires = db
                .query_row(
                    "SELECT expires_ns FROM agent_tasks WHERE id=?1 AND ended_ns IS NULL",
                    [task],
                    |r| r.get(0),
                )
                .optional()?;
            match expires {
                None => Ok((false, None)),
                Some(end) if self.expired(task, end, now)? => Ok((false, Some(now.wall_ns))),
                Some(_) => Ok((Self::active_task(db, task, now.wall_ns)?.is_some(), None)),
            }
        })?;
        if let Some(at) = expired {
            // What was seen counts, even if a clock has been corrected since.
            self.write(|db| Self::end_expired(db, task, at))?;
        }
        if active {
            Ok(())
        } else {
            Err(Error::Unauthenticated)
        }
    }

    /// Whether either clock has reached the end of `task`, whose wall-clock end is
    /// `expires`.
    fn expired(&self, task: i64, expires: i64, now: Now) -> Result<bool> {
        Ok(now.wall_ns >= expires || !self.within_deadline(task, now)?)
    }

    /// End `task` for good as expired at the wall time `at`, recorded by a trigger. If
    /// something else ended it first, that stands.
    fn end_expired(db: &Connection, task: i64, at: i64) -> Result<()> {
        db.execute(
            "UPDATE agent_tasks SET ended_ns=?2, ended_reason='expired'
             WHERE id=?1 AND ended_ns IS NULL",
            params![task, at],
        )?;
        Ok(())
    }

    /// The tenant of `task`, if it may be used at the wall time `now`. The caller also
    /// checks [`Self::within_deadline`].
    fn active_task(db: &Connection, task: i64, now: i64) -> Result<Option<i64>> {
        Ok(db
            .query_row(
                &format!(
                    "SELECT k.tenant_id FROM {ACTIVE_TASK}
                     WHERE k.id=?1 AND k.issued_ns<=?2 AND ?2<k.expires_ns"
                ),
                params![task, now],
                |r| r.get(0),
            )
            .optional()?)
    }

    /// Issue a replacement for the credential with public id `credential`: the same
    /// service account and scope, under a new id and token. No grant changes, so
    /// a permission withdrawn from the account stays withdrawn. The original keeps
    /// working until [`Self::revoke`], which would hold its undelivered batches.
    ///
    /// Needs the right to issue and to revoke, as finishing a rotation takes both.
    /// A revoked credential or one of a disabled account is refused. So is one for log
    /// metadata whose grant is gone, as its replacement could never read either.
    pub(crate) fn rotate(&self, key: &Key, tenant: &str, credential: &str) -> Result<Credential> {
        self.write(|db| {
            let manager = Self::manager(db, key)?;
            let (tenant_id, _) =
                Self::tenant_by_id(db, manager, tenant, Permission::IssueCredential)?;
            Self::tenant_by_id(db, manager, tenant, Permission::RevokeCredential)?;
            let (original, reader, active): (i64, bool, bool) = db
                .query_row(
                    &format!(
                        "SELECT o.id, o.log_metadata_grant IS NOT NULL,
                             EXISTS(SELECT 1 FROM {ACTIVE_CREDENTIAL} WHERE c.id=o.id
                                 AND (c.log_metadata_grant IS NULL OR {}))
                         FROM credentials o WHERE o.public_id=?1 AND o.tenant_id=?2",
                        Permission::ReadLogMetadata.allowed_sql()
                    ),
                    params![credential, tenant_id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?
                .ok_or(Error::Missing)?;
            if !active {
                return Err(Error::Conflict);
            }
            let id = random_hex::<16>()?;
            let token = random_hex::<32>()?;
            db.execute(
                "INSERT INTO credentials(public_id,digest,tenant_id,service,ingest_logs,ingest_spans,policy_version,principal_id,log_metadata_grant)
                 SELECT ?1,?2,c.tenant_id,c.service,c.ingest_logs,c.ingest_spans,t.policy_version,c.principal_id,c.log_metadata_grant
                 FROM credentials c JOIN tenants t ON t.id=c.tenant_id WHERE c.id=?3",
                params![id, Key::from_secret(token.as_bytes()).0.as_slice(), original],
            )?;
            if reader {
                let new = db.last_insert_rowid();
                Self::record_reader(db, "rotate", manager, new, Some(original))?;
            }
            let principal = db.query_row(
                "SELECT p.public_id FROM credentials c JOIN principals p ON p.id=c.principal_id
                 WHERE c.id=?1",
                [original],
                |r| r.get(0),
            )?;
            Ok(Credential {
                id,
                token,
                principal,
            })
        })
    }

    /// Issue a credential that reads log metadata and does nothing else, for the service
    /// account with public id `account`. The account must hold the right already; this
    /// grants nothing. The credential is bound to that one grant.
    ///
    /// Needs the rights to change grants, to issue credentials and to give this right. Any
    /// that is missing, a tenant or account that is missing, and one of another tenant or
    /// kind look alike. A stale revision, a disabled account and one without the right are
    /// conflicts.
    ///
    /// No route or command reaches this yet.
    pub fn issue_log_reader(
        &self,
        key: &Key,
        tenant: &str,
        account: &str,
        expected_revision: i64,
    ) -> Result<IssuedLogReader> {
        self.write(|db| {
            let target = Self::policy_target(db, key, tenant, account)?;
            for permission in [Permission::IssueCredential, Permission::GrantLogMetadata] {
                Self::tenant_by_id(db, target.manager, tenant, permission)?;
            }
            target.check(expected_revision)?;
            let id = random_hex::<16>()?;
            let token = random_hex::<32>()?;
            let issued = db.execute(
                "INSERT INTO credentials(public_id,digest,tenant_id,service,ingest_logs,
                     ingest_spans,policy_version,principal_id,log_metadata_grant)
                 SELECT ?1,?2,t.id,p.name,0,0,t.policy_version,p.id,g.id
                 FROM grants g JOIN principals p ON p.id=g.principal_id
                     JOIN tenants t ON t.id=g.tenant_id
                 WHERE p.id=?3 AND t.id=?4 AND g.action='read' AND g.resource='log_metadata'",
                params![
                    id,
                    Key::from_secret(token.as_bytes()).0.as_slice(),
                    target.principal,
                    target.tenant
                ],
            )?;
            if issued != 1 {
                return Err(Error::Conflict);
            }
            let new = db.last_insert_rowid();
            Self::record_reader(db, "issue", target.manager, new, None)?;
            Ok(IssuedLogReader {
                credential: Credential {
                    id,
                    token,
                    principal: account.to_owned(),
                },
                policy_revision: Self::revision(db, target.tenant)?,
            })
        })
    }

    /// Record what `actor` did to a credential for log metadata: internal keys and the
    /// tenant's revision, no secrets. The caller's transaction covers both.
    fn record_reader(
        db: &Connection,
        event: &str,
        actor: i64,
        credential: i64,
        original: Option<i64>,
    ) -> Result<()> {
        let recorded = db.execute(
            "INSERT INTO reader_audit(at_ns,event,actor_id,credential_id,original_id,
                 policy_revision)
             SELECT ?1,?2,?3,c.id,?5,t.policy_version
             FROM credentials c JOIN tenants t ON t.id=c.tenant_id
             WHERE c.id=?4 AND c.log_metadata_grant IS NOT NULL",
            params![clock()?, event, actor, credential, original],
        )?;
        if recorded == 1 {
            Ok(())
        } else {
            Err(Error::Internal)
        }
    }

    /// Decide whether `key` may read log metadata now, and whose. Only a credential from
    /// [`Self::issue_log_reader`] or its rotation may, while it and its service account
    /// are active and the grant it was issued for is still there. Anything that is not an
    /// active credential, such as an owner, member or task token, is unauthenticated, any
    /// other credential denied, and an authority that cannot be read refuses.
    pub fn log_metadata_access(&self, key: &Key) -> Result<LogMetadataAccess> {
        let reader = self.read(|db| Self::log_reader(db, key))?;
        Ok(LogMetadataAccess {
            key: key.clone(),
            reader,
        })
    }

    fn log_reader(db: &Connection, key: &Key) -> Result<LogReader> {
        let (reader, allowed) = db
            .query_row(
                &format!(
                    "SELECT c.id, COALESCE(c.log_metadata_grant,0), t.id, p.public_id, {}
                     FROM {ACTIVE_CREDENTIAL} WHERE c.digest=?1",
                    Permission::ReadLogMetadata.allowed_sql()
                ),
                [key.0.as_slice()],
                |r| {
                    let reader = LogReader {
                        credential: r.get(0)?,
                        grant: r.get(1)?,
                        tenant: r.get(2)?,
                        principal: r.get(3)?,
                    };
                    Ok((reader, r.get::<_, bool>(4)?))
                },
            )
            .optional()?
            .ok_or(Error::Unauthenticated)?;
        if !allowed {
            return Err(Error::Denied);
        }
        Ok(reader)
    }

    /// The whole decision again, and for the same reader as at the start.
    fn still_reads(db: &Connection, access: &LogMetadataAccess) -> Result<()> {
        if Self::log_reader(db, &access.key)? == access.reader {
            Ok(())
        } else {
            Err(Error::Unauthenticated)
        }
    }

    /// Decide again, before each query, page and fetch. Nothing is held afterwards, so
    /// the store is read with the authority free, and a change made meanwhile is seen by
    /// the next decision, at the latest [`Self::release_log_metadata`].
    pub fn recheck_log_metadata(&self, access: &LogMetadataAccess) -> Result<()> {
        self.read(|db| Self::still_reads(db, access))
    }

    /// Decide a last time and hand `result` over to `to` in one step that no change of the
    /// authority can come between, from this process or another. Whatever ends the access
    /// is either committed before, and `result` is dropped, or after the handover.
    ///
    /// The step only moves `result` into the channel: prepare it completely before, and
    /// send it to the client after. What was handed over cannot be called back. If nobody
    /// waits for it any more it is dropped.
    pub fn release_log_metadata<T>(
        &self,
        access: &LogMetadataAccess,
        result: T,
        to: tokio::sync::oneshot::Sender<T>,
    ) -> Result<()> {
        // Outside the closure, so that a large result is dropped with the authority free.
        let mut parcel = Some((to, result));
        let unclaimed = self.read(|db| {
            Self::still_reads(db, access)?;
            // The decision has read the database, so this transaction keeps any other
            // process from committing until it ends, and the mutex this one.
            let (to, result) = parcel.take().ok_or(Error::Internal)?;
            Ok(to.send(result).err())
        })?;
        drop(unclaimed);
        Ok(())
    }

    /// The service account with public id `account` in the tenant with public id
    /// `tenant`, if `key` may change its grants. A tenant without the grant, and an
    /// account of another tenant, look exactly like missing ones.
    fn policy_target(
        db: &Connection,
        key: &Key,
        tenant: &str,
        account: &str,
    ) -> Result<PolicyTarget> {
        let manager = Self::manager(db, key)?;
        let (tenant, revision) = Self::tenant_by_id(db, manager, tenant, Permission::ChangeGrants)?;
        db.query_row(
            "SELECT id, disabled_at IS NOT NULL FROM principals
             WHERE public_id=?1 AND tenant_id=?2 AND kind='service_account'",
            params![account, tenant],
            |r| {
                Ok(PolicyTarget {
                    manager,
                    tenant,
                    principal: r.get(0)?,
                    over: r.get(1)?,
                    revision,
                })
            },
        )
        .optional()?
        .ok_or(Error::Missing)
    }

    /// The grants of one service account, for a caller that may change them.
    pub(crate) fn account_grants(
        &self,
        key: &Key,
        tenant: &str,
        account: &str,
    ) -> Result<AccountGrants> {
        self.read(|db| {
            let target = Self::policy_target(db, key, tenant, account)?;
            Self::held(db, &target, "disabled")
        })
    }

    /// What `target` holds. `over` names its state if it is not active.
    fn held(db: &Connection, target: &PolicyTarget, over: &'static str) -> Result<AccountGrants> {
        let mut grants = Vec::new();
        for permission in AccountPermission::ALL {
            if Self::granted(db, target.principal, Some(target.tenant), permission.into())? {
                grants.push(permission);
            }
        }
        Ok(AccountGrants {
            policy_revision: target.revision,
            state: if target.over { over } else { "active" },
            grants,
        })
    }

    /// Decide whether `key` may make `change`, and to what. A stale revision or a
    /// disabled account is a conflict. Giving the right to read log metadata takes the
    /// right to do so, without which the tenant looks missing; taking it away does not.
    fn grant_change_target(
        db: &Connection,
        key: &Key,
        tenant: &str,
        account: &str,
        change: &GrantChange,
    ) -> Result<PolicyTarget> {
        if !change.well_formed() {
            return Err(Error::Invalid);
        }
        let target = Self::policy_target(db, key, tenant, account)?;
        if change.add.contains(&AccountPermission::ReadLogMetadata) {
            Self::tenant_by_id(db, target.manager, tenant, Permission::GrantLogMetadata)?;
        }
        target.check(change.expected_revision)?;
        Ok(target)
    }

    /// Refuse a change that is bound to fail, before anything waits for it.
    pub(crate) fn check_grant_change(
        &self,
        key: &Key,
        tenant: &str,
        account: &str,
        change: &GrantChange,
    ) -> Result<()> {
        self.read(|db| Self::grant_change_target(db, key, tenant, account, change).map(drop))
    }

    /// Make `change` in the caller's write transaction, after deciding it there,
    /// and return the tenant's new policy revision. Only for
    /// [`crate::ingest::App::change_grants`], which orders it against commits.
    pub(crate) fn change_grants(
        db: &Connection,
        key: &Key,
        tenant: &str,
        account: &str,
        change: &GrantChange,
    ) -> Result<i64> {
        let target = Self::grant_change_target(db, key, tenant, account, change)?;
        Self::apply_grants(db, &target, change)
    }

    /// Make `change`, which was decided for `target` in the same transaction, and return
    /// the tenant's new policy revision.
    fn apply_grants(db: &Connection, target: &PolicyTarget, change: &GrantChange) -> Result<i64> {
        let by = By::GrantChange(target.manager);
        for permission in &change.remove {
            if !Self::withdraw(
                db,
                by,
                target.principal,
                target.tenant,
                (*permission).into(),
            )? {
                return Err(Error::Conflict);
            }
        }
        for permission in &change.add {
            if !Self::grant(
                db,
                by,
                target.principal,
                target.tenant,
                (*permission).into(),
            )? {
                return Err(Error::Conflict);
            }
        }
        // The grant triggers advanced it.
        Self::revision(db, target.tenant)
    }

    fn revision(db: &Connection, tenant: i64) -> Result<i64> {
        Ok(db.query_row(
            "SELECT policy_version FROM tenants WHERE id=?1",
            [tenant],
            |r| r.get(0),
        )?)
    }

    /// The members after public id `after` of the tenant with public id `tenant`, and that
    /// tenant's policy revision, as [`Self::tenant_principals`].
    pub(crate) fn members(
        &self,
        key: &Key,
        tenant: &str,
        after: &str,
    ) -> Result<(i64, Page<PrincipalEntry>)> {
        self.read(|db| {
            let manager = Self::manager(db, key)?;
            let (tenant, revision) =
                Self::tenant_by_id(db, manager, tenant, Permission::ManageMembers)?;
            let mut stmt = db.prepare(
                "SELECT p.public_id, m.name, m.revoked_ns IS NOT NULL
                 FROM members m JOIN principals p ON p.id=m.principal_id
                 WHERE m.tenant_id=?1 AND p.public_id > ?2 ORDER BY p.public_id LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![tenant, after, PAGE as i64 + 1], |r| {
                Ok(PrincipalEntry {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    state: if r.get(2)? { "revoked" } else { "active" },
                })
            })?;
            let page = Page::new(rows.collect::<rusqlite::Result<_>>()?, |p| &p.id);
            Ok((revision, page))
        })
    }

    /// Create a member of the tenant with public id `tenant` and return its token, which
    /// is not stored. It holds no grant, so it can do nothing yet.
    pub(crate) fn create_member(
        &self,
        key: &Key,
        tenant: &str,
        spec: MemberConfig,
    ) -> Result<CreatedMember> {
        self.write(|db| {
            let manager = Self::manager(db, key)?;
            if !name_ok(&spec.name) {
                return Err(Error::Invalid);
            }
            let (tenant, revision) =
                Self::tenant_by_id(db, manager, tenant, Permission::ManageMembers)?;
            let taken: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM members WHERE tenant_id=?1 AND name=?2)",
                params![tenant, spec.name],
                |r| r.get(0),
            )?;
            if taken || revision != spec.expected_revision {
                return Err(Error::Conflict);
            }
            let id = random_hex::<16>()?;
            let token = random_hex::<32>()?;
            db.execute(
                "INSERT INTO principals(public_id,kind,name) VALUES(?1,'human',?2)",
                params![id, spec.name],
            )?;
            let member = db.last_insert_rowid();
            db.execute(
                "INSERT INTO members(principal_id,tenant_id,name,digest) VALUES(?1,?2,?3,?4)",
                params![
                    member,
                    tenant,
                    spec.name,
                    Key::from_secret(token.as_bytes()).0.as_slice()
                ],
            )?;
            let policy_revision = Self::record_member(db, "create", manager, member)?;
            Ok(CreatedMember {
                member: CreatedPrincipal {
                    account: PrincipalEntry {
                        id,
                        name: spec.name,
                        state: "active",
                    },
                    policy_revision,
                },
                token,
            })
        })
    }

    /// The member with public id `member` of the tenant with public id `tenant`, if `key`
    /// may manage it. A tenant without the grant, a member of another tenant and any other
    /// principal look exactly like missing ones.
    fn member_target(
        db: &Connection,
        key: &Key,
        tenant: &str,
        member: &str,
    ) -> Result<PolicyTarget> {
        let manager = Self::manager(db, key)?;
        let (tenant, revision) =
            Self::tenant_by_id(db, manager, tenant, Permission::ManageMembers)?;
        db.query_row(
            "SELECT p.id, m.revoked_ns IS NOT NULL
             FROM members m JOIN principals p ON p.id=m.principal_id
             WHERE p.public_id=?1 AND m.tenant_id=?2",
            params![member, tenant],
            |r| {
                Ok(PolicyTarget {
                    manager,
                    tenant,
                    principal: r.get(0)?,
                    over: r.get(1)?,
                    revision,
                })
            },
        )
        .optional()?
        .ok_or(Error::Missing)
    }

    pub(crate) fn member_grants(
        &self,
        key: &Key,
        tenant: &str,
        member: &str,
    ) -> Result<AccountGrants> {
        self.read(|db| {
            let target = Self::member_target(db, key, tenant, member)?;
            Self::held(db, &target, "revoked")
        })
    }

    /// Change a member's grants by the rules of [`Self::change_grants`], and return the
    /// tenant's new policy revision. A member can only be given the right to read status,
    /// on which no commit depends, so this is not ordered against any.
    pub(crate) fn change_member_grants(
        &self,
        key: &Key,
        tenant: &str,
        member: &str,
        change: &GrantChange,
    ) -> Result<i64> {
        let mut named = change.add.iter().chain(&change.remove);
        if !change.well_formed() || named.any(|p| *p != AccountPermission::ReadStatus) {
            return Err(Error::Invalid);
        }
        self.write(|db| {
            let target = Self::member_target(db, key, tenant, member)?;
            target.check(change.expected_revision)?;
            Self::apply_grants(db, &target, change)
        })
    }

    /// Give a member another token. The old one stops working in the same transaction.
    pub(crate) fn replace_member_token(
        &self,
        key: &Key,
        tenant: &str,
        member: &str,
        expected_revision: i64,
    ) -> Result<ReplacedToken> {
        self.write(|db| {
            let target = Self::member_target(db, key, tenant, member)?;
            target.check(expected_revision)?;
            let token = random_hex::<32>()?;
            db.execute(
                "UPDATE members SET digest=?2 WHERE principal_id=?1",
                params![
                    target.principal,
                    Key::from_secret(token.as_bytes()).0.as_slice()
                ],
            )?;
            let policy_revision =
                Self::record_member(db, "replace_token", target.manager, target.principal)?;
            Ok(ReplacedToken {
                token,
                policy_revision,
            })
        })
    }

    /// End a membership for good and return the tenant's policy revision. Repeating it
    /// changes and records nothing, whatever revision it names, as [`Self::disable`].
    pub(crate) fn revoke_member(
        &self,
        key: &Key,
        tenant: &str,
        member: &str,
        expected_revision: i64,
    ) -> Result<i64> {
        self.write(|db| {
            let target = Self::member_target(db, key, tenant, member)?;
            if target.over {
                return Ok(target.revision);
            }
            target.check(expected_revision)?;
            db.execute(
                "UPDATE members SET digest=NULL, revoked_ns=?2 WHERE principal_id=?1",
                params![target.principal, clock()?],
            )?;
            Self::record_member(db, "revoke", target.manager, target.principal)
        })
    }

    /// Record what `actor` did to a member and return the tenant's policy revision, which
    /// the change has advanced. The caller's transaction covers both.
    fn record_member(db: &Connection, event: &str, actor: i64, member: i64) -> Result<i64> {
        let recorded = db
            .query_row(
                "INSERT INTO member_audit(at_ns,event,actor_id,member_id,policy_revision)
                 SELECT ?1,?2,?3,m.principal_id,t.policy_version
                 FROM members m JOIN tenants t ON t.id=m.tenant_id WHERE m.principal_id=?4
                 RETURNING policy_revision",
                params![clock()?, event, actor, member],
                |r| r.get(0),
            )
            .optional()?;
        recorded.ok_or(Error::Internal)
    }

    /// Decide whether `key` may disable the principal of this kind with public id `id` in
    /// the tenant with public id `tenant`. A tenant without the grant, a principal of
    /// another tenant and one of another kind look exactly like missing ones.
    ///
    /// A stale revision is a conflict, unless the principal is disabled already: then
    /// nothing is left to decide on an old view, and whoever lost the first reply must be
    /// able to repeat the request as it was.
    fn disable_target(
        db: &Connection,
        key: &Key,
        tenant: &str,
        kind: PrincipalKind,
        id: &str,
        expected_revision: i64,
    ) -> Result<DisableTarget> {
        let manager = Self::manager(db, key)?;
        let (tenant, revision) = Self::tenant_by_id(db, manager, tenant, kind.disable())?;
        let (principal, disabled) = db
            .query_row(
                "SELECT id, disabled_at IS NOT NULL FROM principals
                 WHERE public_id=?1 AND tenant_id=?2 AND kind=?3",
                params![id, tenant, kind.name()],
                |r| Ok((r.get(0)?, r.get::<_, bool>(1)?)),
            )
            .optional()?
            .ok_or(Error::Missing)?;
        if !disabled && revision != expected_revision {
            return Err(Error::Conflict);
        }
        Ok(DisableTarget {
            manager,
            tenant,
            principal,
            disabled,
            revision,
        })
    }

    /// The result for a principal that is disabled.
    fn disabled(db: &Connection, target: &DisableTarget, revision: i64) -> Result<Disabled> {
        let mut stmt = db.prepare("SELECT id FROM credentials WHERE principal_id=?1")?;
        let rows = stmt.query_map([target.principal], |r| r.get::<_, i64>(0))?;
        let credentials = rows
            .map(|id| Ok((target.tenant as u64, id? as u64)))
            .collect::<Result<_>>()?;
        Ok(Disabled {
            policy_revision: revision,
            credentials,
        })
    }

    /// Refuse a disable that is bound to fail, before anything waits for it, and answer
    /// one that was already made. `None` if it is still to be made.
    pub(crate) fn check_disable(
        &self,
        key: &Key,
        tenant: &str,
        kind: PrincipalKind,
        id: &str,
        expected_revision: i64,
    ) -> Result<Option<Disabled>> {
        self.read(|db| {
            let target = Self::disable_target(db, key, tenant, kind, id, expected_revision)?;
            if !target.disabled {
                return Ok(None);
            }
            Self::disabled(db, &target, target.revision).map(Some)
        })
    }

    /// Disable a principal for good in the caller's write transaction, after deciding it
    /// there, and record that. Repeating it changes and records nothing.
    ///
    /// Triggers advance the revision and end the tasks of an agent. A service account may
    /// only be disabled through [`crate::ingest::App::disable_service_account`], which
    /// orders that against commits.
    pub(crate) fn disable(
        db: &Connection,
        key: &Key,
        tenant: &str,
        kind: PrincipalKind,
        id: &str,
        expected_revision: i64,
    ) -> Result<Disabled> {
        let target = Self::disable_target(db, key, tenant, kind, id, expected_revision)?;
        if target.disabled {
            return Self::disabled(db, &target, target.revision);
        }
        let at = clock()?;
        let changed = db.execute(
            "UPDATE principals SET disabled_at=?2 WHERE id=?1 AND disabled_at IS NULL",
            params![target.principal, at],
        )?;
        let recorded = db.execute(
            "INSERT INTO principal_audit(at_ns,event,actor_id,tenant_id,principal_id,
                 policy_revision)
             SELECT ?1,'disable',?2,id,?4,policy_version FROM tenants WHERE id=?3",
            params![at, target.manager, target.tenant, target.principal],
        )?;
        if (changed, recorded) != (1, 1) {
            return Err(Error::Internal);
        }
        let revision = db.query_row(
            "SELECT policy_version FROM tenants WHERE id=?1",
            [target.tenant],
            |r| r.get(0),
        )?;
        Self::disabled(db, &target, revision)
    }

    /// Disable an agent for good, which ends its tasks in the same transaction, and
    /// return the tenant's policy revision.
    pub(crate) fn disable_agent(
        &self,
        key: &Key,
        tenant: &str,
        agent: &str,
        expected_revision: i64,
    ) -> Result<i64> {
        let kind = PrincipalKind::Agent;
        self.write(|db| Self::disable(db, key, tenant, kind, agent, expected_revision))
            .map(|done| done.policy_revision)
    }

    /// Run `f` in one write transaction, committed only if it succeeds. Failures
    /// are reported as in [`Self::read`].
    pub(crate) fn write<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let transaction = || {
            let mut db = self.db()?;
            let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let done = f(&tx)?;
            tx.commit()?;
            Ok(done)
        };
        transaction().map_err(retryable)
    }

    /// Run `f` on one consistent snapshot of the authority. If that cannot be
    /// read, the answer is a retryable refusal.
    fn read<T>(&self, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
        let snapshot = || {
            let mut db = self.db()?;
            let tx = db.transaction()?;
            f(&tx)
        };
        snapshot().map_err(retryable)
    }

    /// Bind `permission` on `tenant` to `principal` and record that. False if it
    /// already was. The caller's transaction covers both.
    fn grant(
        db: &Connection,
        by: By,
        principal: i64,
        tenant: i64,
        permission: Permission,
    ) -> Result<bool> {
        let (action, resource) = permission.parts();
        let added = db.execute(
            "INSERT INTO grants(principal_id,tenant_id,action,resource)
             VALUES(?1,?2,?3,?4) ON CONFLICT DO NOTHING",
            params![principal, tenant, action, resource],
        )?;
        if added == 1 {
            Self::record(db, by, "add", principal, tenant, permission)?;
        }
        Ok(added == 1)
    }

    /// The opposite of [`Self::grant`]. False if it was not bound.
    fn withdraw(
        db: &Connection,
        by: By,
        principal: i64,
        tenant: i64,
        permission: Permission,
    ) -> Result<bool> {
        let (action, resource) = permission.parts();
        let removed = db.execute(
            "DELETE FROM grants
             WHERE principal_id=?1 AND tenant_id=?2 AND action=?3 AND resource=?4",
            params![principal, tenant, action, resource],
        )?;
        if removed == 1 {
            Self::record(db, by, "remove", principal, tenant, permission)?;
        }
        Ok(removed == 1)
    }

    /// Add one audit record: internal keys and the tenant's revision, no secrets.
    fn record(
        db: &Connection,
        by: By,
        change: &str,
        principal: i64,
        tenant: i64,
        permission: Permission,
    ) -> Result<()> {
        let (source, actor) = by.parts();
        let (action, resource) = permission.parts();
        let recorded = db.execute(
            "INSERT INTO grant_audit(at_ns,source,actor_id,tenant_id,principal_id,change,
                 action,resource,policy_revision)
             SELECT ?1,?2,?3,id,?5,?6,?7,?8,policy_version FROM tenants WHERE id=?4",
            params![
                now_ns(),
                source,
                actor,
                tenant,
                principal,
                change,
                action,
                resource
            ],
        )?;
        if recorded == 1 {
            Ok(())
        } else {
            Err(Error::Internal)
        }
    }

    /// Issue a credential for the tenant's service account named `service`,
    /// creating that principal on first use. The requested permissions are the
    /// credential's own scope, so they never extend another credential.
    ///
    /// Only a principal created here is granted them, and reading status with them.
    /// An existing one must already hold every requested permission, or nothing is
    /// issued: giving rights back takes [`Self::change_grants`]. Reading status
    /// cannot be requested, so lacking it refuses nothing and is not repaired.
    pub fn issue(&self, key: &Key, tenant: &str, spec: CredentialConfig) -> Result<Credential> {
        let mut db = self.db()?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::Internal)?;
        let manager = Self::manager(&tx, key)?;
        if !name_ok(&spec.service)
            || spec.permissions.is_empty()
            || spec.permissions.len() > 2
            || (spec.permissions.len() == 2 && spec.permissions[0] == spec.permissions[1])
        {
            return Err(Error::Invalid);
        }
        let tenant_id = Self::managed_tenant(&tx, manager, tenant, Permission::IssueCredential)?;
        let created = tx.execute(
            "INSERT INTO principals(public_id,kind,tenant_id,name)
             VALUES(?1,'service_account',?2,?3) ON CONFLICT(tenant_id,kind,name) DO NOTHING",
            params![random_hex::<16>()?, tenant_id, spec.service],
        )? == 1;
        let (principal_id, principal, disabled): (i64, String, bool) = tx.query_row(
            "SELECT id,public_id,disabled_at IS NOT NULL FROM principals
             WHERE tenant_id=?1 AND kind='service_account' AND name=?2",
            params![tenant_id, spec.service],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        if disabled {
            return Err(Error::Conflict);
        }
        let requested = spec.permissions.iter().map(|action| (*action).into());
        if created {
            for permission in requested.chain([Permission::ReadStatus]) {
                let by = By::FirstIssue(manager);
                Self::grant(&tx, by, principal_id, tenant_id, permission)?;
            }
        } else {
            for permission in requested {
                if !Self::granted(&tx, principal_id, Some(tenant_id), permission)? {
                    return Err(Error::Conflict);
                }
            }
        }
        let id = random_hex::<16>()?;
        let token = random_hex::<32>()?;
        tx.execute(
            "INSERT INTO credentials(public_id,digest,tenant_id,service,ingest_logs,ingest_spans,policy_version,principal_id)
             SELECT ?1,?2,id,?4,?5,?6,policy_version,?7 FROM tenants WHERE id=?3",
            params![
                id,
                Key::from_secret(token.as_bytes()).0.as_slice(),
                tenant_id,
                spec.service,
                spec.permissions.contains(&Action::IngestLogs),
                spec.permissions.contains(&Action::IngestSpans),
                principal_id
            ],
        )?;
        tx.commit()?;
        Ok(Credential {
            id,
            token,
            principal,
        })
    }

    /// Resolve a tenant name and public credential id to their numeric
    /// ingest-log keys. Makes no decision: never expose its result to a caller.
    pub fn resolve(&self, tenant: &str, public_id: &str) -> Result<(u64, u64)> {
        let db = self.db()?;
        db.query_row(
            "SELECT t.id AS tenant_id, c.id AS credential_id
             FROM credentials c JOIN tenants t ON t.id = c.tenant_id
             WHERE t.name = ?1 AND c.public_id = ?2",
            params![tenant, public_id],
            |row| {
                Ok((
                    row.get::<_, i64>("tenant_id")? as u64,
                    row.get::<_, i64>("credential_id")? as u64,
                ))
            },
        )
        .optional()
        .map_err(|_| Error::Internal)?
        .ok_or(Error::Missing)
    }

    /// Revoke a credential and return its `(tenant, credential)` ingest-log keys.
    /// Durable: sets `revoked_ns` (never deletes the row), so already-committed
    /// batches stay attributable. The caller then marks the credential's
    /// committed batches with a position-free authority hold
    /// (`SqliteLog::hold_authority`) so they are preserved but never delivered.
    pub fn revoke(&self, key: &Key, tenant: &str, id: &str) -> Result<(u64, u64)> {
        let mut db = self.db()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let manager = Self::manager(&tx, key)?;
        let tenant_id = Self::managed_tenant(&tx, manager, tenant, Permission::RevokeCredential)?;
        let (credential, reader): (i64, bool) = tx
            .query_row(
                "SELECT id, log_metadata_grant IS NOT NULL
                 FROM credentials WHERE public_id=?1 AND tenant_id=?2",
                params![id, tenant_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?
            .ok_or(Error::Missing)?;
        // Idempotent: only set `revoked_ns` once, so a retried revoke (e.g. a
        // crash between revoke and hold) never overwrites the original
        // revocation time.
        let changed = tx.execute(
            "UPDATE credentials SET revoked_ns=?2 WHERE id=?1 AND revoked_ns IS NULL",
            params![credential, now_ns()],
        )?;
        if reader && changed == 1 {
            Self::record_reader(&tx, "revoke", manager, credential, None)?;
        }
        tx.commit()?;
        Ok((tenant_id as u64, credential as u64))
    }

    /// Recheck a committed batch's credential before dispatch (I3b sink
    /// consumer). The consumer has only the numeric ids stored on the batch,
    /// not a bearer, so this returns whether that credential is still active
    /// (present, not revoked, and its principal not disabled). A grant removed
    /// after the commit does not matter: the batch was accepted under it.
    pub fn credential_active(&self, tenant: u64, credential: u64) -> Result<bool> {
        let db = self.db()?;
        db.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM {ACTIVE_CREDENTIAL} WHERE c.id=?1 AND c.tenant_id=?2)"
            ),
            params![credential as i64, tenant as i64],
            |r| r.get(0),
        )
        .map_err(|_| Error::Internal)
    }

    /// Resolve a numeric tenant id (the ingest-log key) back to its name.
    /// Used by the sink consumer to stamp the authority-derived tenant onto a
    /// replayed record, never a client-controlled claim.
    pub fn tenant_name(&self, tenant: u64) -> Result<String> {
        let db = self.db()?;
        db.query_row(
            "SELECT name FROM tenants WHERE id=?1",
            params![tenant as i64],
            |r| r.get(0),
        )
        .optional()
        .map_err(|_| Error::Internal)?
        .ok_or(Error::Missing)
    }

    /// All credentials that are not active (see [`Self::credential_active`]) as
    /// `(tenant_id, credential_id)` pairs, for hold reconciliation on reopen.
    pub fn inactive_credentials(&self) -> Result<Vec<(u64, u64)>> {
        let db = self.db()?;
        let mut stmt = db
            .prepare(&format!(
                "SELECT tenant_id, id FROM credentials
                 WHERE id NOT IN (SELECT c.id FROM {ACTIVE_CREDENTIAL})"
            ))
            .map_err(|_| Error::Internal)?;
        let rows = stmt
            .query_map([], |r| {
                Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64))
            })
            .map_err(|_| Error::Internal)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::Internal)
    }

    /// Authorize an ingest action and produce the trusted grant.
    pub fn authorize(&self, key: &Key, action: Action) -> Result<Grant> {
        self.decide(key, action.into())
    }

    /// Authorize the status read (C15). The tenant comes only from this grant,
    /// never from a request parameter, so a credential can only ever read its
    /// own tenant's status. There is no owner or admin exception.
    pub fn authorize_status(&self, key: &Key) -> Result<Grant> {
        self.decide(key, Permission::ReadStatus)
    }

    /// Decide for a credential on its own tenant. Default-deny: an unknown or
    /// inactive credential is unauthenticated, a missing grant or scope denied,
    /// and an authority that cannot be read refuses the request.
    fn decide(&self, key: &Key, permission: Permission) -> Result<Grant> {
        let db = self.db()?;
        let (grant, allowed) = db
            .query_row(
                &format!(
                    "SELECT c.id AS credential_id, c.public_id, c.tenant_id AS tenant_id,
                            c.service, t.capture, t.policy_version, {} AS allowed
                     FROM {ACTIVE_CREDENTIAL} WHERE c.digest = ?1",
                    permission.allowed_sql()
                ),
                [key.0.as_slice()],
                |row| {
                    Ok((
                        Grant {
                            credential_id: row.get::<_, i64>("credential_id")? as u64,
                            tenant_id: row.get::<_, i64>("tenant_id")? as u64,
                            public_id: row.get("public_id")?,
                            service: row.get("service")?,
                            capture: if row.get::<_, bool>("capture")? {
                                Capture::Full
                            } else {
                                Capture::MetadataOnly
                            },
                            policy_version: row.get::<_, i64>("policy_version")? as u64,
                        },
                        row.get::<_, bool>("allowed")?,
                    ))
                },
            )
            .optional()
            // Retryable: the authority may only be busy.
            .map_err(|_| Error::Unavailable)?
            .ok_or(Error::Unauthenticated)?;
        if !allowed {
            return Err(Error::Denied);
        }
        Ok(grant)
    }
}

/// Pre-commit authorization recheck (I2 seam) for one signal's log. Called by
/// the log writer inside its group transaction, immediately before COMMIT, while
/// it holds the shared commit barrier. Lock order is therefore barrier, then
/// authority. [`crate::ingest::App::order_change`] follows it, and
/// [`Authority::revoke`] releases the authority before anything waits for a
/// writer.
///
/// It repeats the whole decision on current state instead of comparing
/// revisions, so an unrelated policy change does not refuse the batch. Only the
/// capture policy cannot be repeated, because it already shaped the payload: a
/// batch prepared before that last changed is refused.
pub(crate) struct CommitCheck {
    pub authority: Arc<Authority>,
    pub action: Action,
}

impl observer_ingest_log::CommitGuard for CommitCheck {
    fn allow(
        &self,
        tenant: observer_ingest_log::TenantId,
        credential: observer_ingest_log::CredentialId,
        policy_version: u64,
    ) -> observer_ingest_log::Result<bool> {
        use observer_ingest_log::{Error as LogError, ErrorKind};
        let db = self
            .authority
            .db()
            .map_err(|_| LogError::new(ErrorKind::Io, "authority lock poisoned"))?;
        db.query_row(
            &format!(
                "SELECT EXISTS(SELECT 1 FROM {ACTIVE_CREDENTIAL} WHERE c.id=?1 AND c.tenant_id=?2
                    AND {} AND ?3 BETWEEN t.capture_revision AND t.policy_version)",
                Permission::from(self.action).allowed_sql()
            ),
            params![credential as i64, tenant as i64, policy_version as i64],
            |r| r.get(0),
        )
        .map_err(|e| LogError::new(ErrorKind::Io, format!("authority recheck: {e}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// [`end_tasks`] on its own. `agents.rs` runs a whole upgrade over a live task.
    #[test]
    fn a_later_upgrade_ends_every_task() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(SCHEMA).unwrap();
        let tx = db.unchecked_transaction().unwrap();
        upgrade(&tx).unwrap();
        tx.execute_batch(
            "INSERT INTO tenants(name,capture,policy_version,public_id) VALUES('a',0,1,'a');
             INSERT INTO principals(public_id,kind,name,first_owner) VALUES('o','human','o',1);
             INSERT INTO principals(public_id,kind,tenant_id,name) VALUES('g','agent',1,'g');
             INSERT INTO agent_tasks(public_id,digest,tenant_id,agent_id,delegator_id,task,scope,
                     issued_ns,expires_ns)
                 VALUES('x','x',1,2,1,'t','read:status',1,2),('y','y',1,2,1,'t','read:status',1,2);",
        )
        .unwrap();
        end_tasks(&tx, "upgrade").unwrap();
        let ended = "SELECT count(*) FROM agent_tasks k JOIN task_audit a ON a.task_id=k.id
             WHERE k.ended_reason='upgrade' AND a.event='end' AND a.reason='upgrade'";
        let ended: i64 = tx.query_row(ended, [], |r| r.get(0)).unwrap();
        assert_eq!(ended, 2);
        assert!(tx
            .execute("UPDATE agent_tasks SET ended_ns=NULL", [])
            .is_err());
    }

    /// An authority where the owner may issue tasks to one agent.
    struct Fixture {
        dir: PathBuf,
        authority: Authority,
        owner: Key,
        tenant: String,
        agent: String,
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    const SECOND: i64 = 1_000_000_000;
    /// The wall time and elapsed time at which the tests issue.
    const WALL: i64 = 1_800_000_000 * SECOND;
    const ELAPSED: Duration = Duration::from_secs(1000);

    fn fixture() -> Fixture {
        let name = format!("observe-authority-{}", random_hex::<8>().unwrap());
        let dir = std::env::temp_dir().join(name);
        DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let authority = Authority::open(&dir, true).unwrap();
        authority.provision(&dir, false).unwrap();
        let ticket = fs::read_to_string(dir.join("bootstrap.token")).unwrap();
        let owner = authority.bootstrap(&Key::from_token(ticket.trim()).unwrap());
        let owner = Key::from_token(&owner.unwrap().token).unwrap();
        let alpha = TenantConfig {
            tenant: "alpha".into(),
            capture: Capture::Full,
        };
        authority.create_tenant(&owner, alpha).unwrap();
        let tenant: String = {
            let db = authority.db().unwrap();
            db.query_row("SELECT public_id FROM tenants", [], |r| r.get(0))
                .unwrap()
        };
        assert!(authority.allow_agent_tasks(&dir, &tenant).unwrap());
        let mut f = Fixture {
            dir,
            authority,
            owner,
            tenant,
            agent: String::new(),
        };
        let spec = AgentConfig {
            name: "triage".into(),
            expected_revision: f.value("SELECT policy_version FROM tenants"),
        };
        let agent = f.authority.create_agent(&f.owner, &f.tenant, spec);
        f.agent = agent.unwrap().account.id;
        f
    }

    impl Fixture {
        fn value(&self, sql: &str) -> i64 {
            let db = self.authority.db().unwrap();
            db.query_row(sql, [], |r| r.get(0)).unwrap()
        }

        /// Set both clocks, in nanoseconds since the tests' time of issue.
        fn at(&self, wall: i64, elapsed: u64) {
            *self.authority.test_now.lock().unwrap() = Some(Ok(Now {
                wall_ns: WALL + wall,
                elapsed: ELAPSED + Duration::from_nanos(elapsed),
            }));
        }

        fn try_issue(&self, lifetime_seconds: i64) -> Result<IssuedTask> {
            let spec = TaskConfig {
                task: "triage".into(),
                expected_revision: self.value("SELECT policy_version FROM tenants"),
                lifetime_seconds,
            };
            self.authority
                .issue_task(&self.owner, &self.tenant, &self.agent, spec)
        }

        /// Issue a task at the time of issue.
        fn issue(&self, lifetime_seconds: i64) -> Key {
            self.at(0, 0);
            Key::from_token(&self.try_issue(lifetime_seconds).unwrap().token).unwrap()
        }

        /// Whether the task may be used now; any error but a refusal fails the test.
        fn works(&self, task: &Key) -> bool {
            match self.authority.status_access(task) {
                Ok(_) => true,
                Err(e) => {
                    assert_eq!(e, Error::Unauthenticated);
                    false
                }
            }
        }

        /// Why each task ended, or `live`.
        fn ends(&self) -> Vec<String> {
            let db = self.authority.db().unwrap();
            let sql = "SELECT COALESCE(ended_reason,'live') FROM agent_tasks ORDER BY id";
            let mut stmt = db.prepare(sql).unwrap();
            let ends = stmt.query_map([], |r| r.get(0)).unwrap();
            ends.map(rusqlite::Result::unwrap).collect()
        }
    }

    /// Expiry is exclusive on both clocks, and the earlier one counts.
    #[test]
    fn a_task_is_valid_from_issue_until_just_before_expiry() {
        assert_eq!((default_lifetime(), MAX_LIFETIME), (300, 900));
        let f = fixture();
        for lifetime in [default_lifetime(), MAX_LIFETIME] {
            let end = lifetime * SECOND;
            for (wall, elapsed, valid) in [
                (0, 0, true),
                (end - 1, end - 1, true),
                (end, 0, false),
                (0, end, false),
                (end - 1, end, false),
                (end, end - 1, false),
                (-1, 0, false),
            ] {
                let task = f.issue(lifetime);
                f.at(wall, elapsed as u64);
                assert_eq!(f.works(&task), valid, "{lifetime} {wall} {elapsed}");
            }
        }
        assert_eq!(f.try_issue(MAX_LIFETIME + 1).err(), Some(Error::Invalid));
    }

    /// Nobody presented the task before it expired, and then the wall clock was set
    /// back: to within its lifetime, to its issue, or before that.
    #[test]
    fn a_clock_set_back_does_not_extend_a_task() {
        let f = fixture();
        let end = 300 * SECOND;
        // Also when only the wall clock reached the end before it was set back.
        for (wall, elapsed) in [(end - 1, end), (0, end), (end, 0)] {
            let task = f.issue(300);
            f.at(wall, elapsed as u64);
            assert!(!f.works(&task));
            assert_eq!(f.ends().last().unwrap(), "expired");
            f.at(0, 0);
            assert!(!f.works(&task), "ended for good");
        }
        // Before its issue it is refused without being ended, but its time runs on.
        let task = f.issue(300);
        f.at(-3600 * SECOND, 299 * SECOND as u64);
        assert!(!f.works(&task));
        assert_eq!(f.ends().last().unwrap(), "live");
        f.at(1, 299 * SECOND as u64);
        assert!(f.works(&task));
        f.at(-3600 * SECOND, end as u64);
        assert!(!f.works(&task));
        assert_eq!(f.ends().last().unwrap(), "expired");

        // Also when issuing another has forgotten the expired one in between.
        let task = f.issue(300);
        f.at(1, end as u64);
        f.try_issue(300).unwrap();
        assert!(!f.authority.deadlines.lock().unwrap().is_empty());
        assert!(!f.works(&task));
    }

    /// The second decision, before a result is released, uses both clocks as well.
    #[test]
    fn a_task_that_ends_during_a_read_is_refused() {
        let f = fixture();
        let end = 300 * SECOND;
        for (wall, elapsed, expected) in [
            (end - 1, end - 1, Ok(())),
            (0, end, Err(Error::Unauthenticated)),
            (end, 0, Err(Error::Unauthenticated)),
        ] {
            let task = f.issue(300);
            let access = f.authority.status_access(&task).unwrap();
            f.at(wall, elapsed as u64);
            assert_eq!(f.authority.recheck_status(&access), expected);
        }
        f.at(0, 0);
        let task = f.try_issue(300).unwrap();
        let access = f
            .authority
            .status_access(&Key::from_token(&task.token).unwrap())
            .unwrap();
        assert_eq!(f.authority.recheck_status(&access), Ok(()));
        f.authority
            .revoke_task(&f.owner, &f.tenant, &task.id)
            .unwrap();
        let refused = Err(Error::Unauthenticated);
        assert_eq!(f.authority.recheck_status(&access), refused);
    }

    /// Without a clock, or without its own record of a task's end, a server refuses.
    #[test]
    fn missing_time_refuses() {
        let f = fixture();
        let task = f.issue(300);
        let access = f.authority.status_access(&task).unwrap();
        *f.authority.test_now.lock().unwrap() = Some(Err(Error::Internal));
        let unavailable = Some(Error::Unavailable);
        assert_eq!(f.authority.status_access(&task).err(), unavailable);
        assert_eq!(f.authority.recheck_status(&access).err(), unavailable);
        assert_eq!(f.try_issue(300).err(), unavailable);
        assert_eq!(f.ends(), ["live"]);

        f.at(0, 0);
        assert!(f.works(&task));
        f.authority.deadlines.lock().unwrap().clear();
        let refused = Err(Error::Unauthenticated);
        assert_eq!(f.authority.recheck_status(&access), refused);
        assert_eq!(f.ends(), ["expired"]);
        assert!(!f.works(&task));
    }

    /// An expiry first seen by the last check, on either clock, ends the task once and
    /// for good, without changing the tenant's policy revision.
    #[test]
    fn an_expiry_seen_during_a_read_is_kept() {
        let f = fixture();
        let end = 300 * SECOND;
        let refused = Err(Error::Unauthenticated);
        let revision = "SELECT policy_version FROM tenants";
        let before = f.value(revision);
        let ended = "SELECT count(*) FROM task_audit WHERE event='end'";
        for (n, (wall, elapsed)) in [(end, 0), (0, end), (end, end)].into_iter().enumerate() {
            let task = f.issue(300);
            let access = f.authority.status_access(&task).unwrap();
            // Refused before its issue, but neither clock says that it expired.
            f.at(-1, end as u64 - 1);
            assert_eq!(f.authority.recheck_status(&access), refused);
            assert_eq!(f.ends().last().unwrap(), "live");
            f.at(end - 1, end as u64 - 1);
            assert_eq!(f.authority.recheck_status(&access), Ok(()));
            assert_eq!(f.ends().last().unwrap(), "live");

            f.at(wall, elapsed as u64);
            assert_eq!(f.authority.recheck_status(&access), refused);
            assert_eq!(f.ends().last().unwrap(), "expired");
            // Not presented again before both clocks are back within its lifetime.
            f.at(0, 0);
            assert_eq!(f.authority.recheck_status(&access), refused);
            assert!(!f.works(&task));
            assert_eq!(f.value(ended), n as i64 + 1, "recorded once");
            let recorded = "SELECT a.at_ns FROM task_audit a JOIN agent_tasks k ON k.id=a.task_id
                JOIN tenants t ON t.id=k.tenant_id
                WHERE a.event='end' AND a.reason='expired' AND a.actor_id IS NULL
                    AND a.policy_revision=t.policy_version ORDER BY a.id DESC";
            assert_eq!(f.value(recorded), WALL + wall);
        }
        assert_eq!(f.value(revision), before);
    }

    /// If the end cannot be recorded, the result is still withheld, and nothing is
    /// half done.
    #[test]
    fn an_expiry_that_cannot_be_recorded_fails_closed() {
        let f = fixture();
        let end = 300 * SECOND;
        let task = f.issue(300);
        let access = f.authority.status_access(&task).unwrap();
        f.at(0, end as u64);
        let batch = |sql: &str| f.authority.db().unwrap().execute_batch(sql).unwrap();
        batch(
            "CREATE TRIGGER broken BEFORE INSERT ON task_audit
                 BEGIN SELECT RAISE(ABORT,'injected'); END;",
        );
        let records = f.value("SELECT count(*) FROM task_audit");
        let unavailable = Err(Error::Unavailable);
        assert_eq!(f.authority.recheck_status(&access), unavailable);
        batch("DROP TRIGGER broken");
        // Readable, but locked against writing; then not even readable.
        let other = Authority::open(&f.dir, false).unwrap();
        for lock in ["BEGIN IMMEDIATE", "BEGIN EXCLUSIVE"] {
            other.db().unwrap().execute_batch(lock).unwrap();
            assert_eq!(f.authority.recheck_status(&access), unavailable);
            other.db().unwrap().execute_batch("ROLLBACK").unwrap();
        }
        assert_eq!(f.ends(), ["live"]);
        assert_eq!(f.value("SELECT count(*) FROM task_audit"), records);
        let refused = Err(Error::Unauthenticated);
        assert_eq!(f.authority.recheck_status(&access), refused);
        assert_eq!(f.ends(), ["expired"]);
        assert_eq!(f.value("SELECT count(*) FROM task_audit"), records + 1);
    }

    /// Whatever ended the task first stays the reason, also if that commits between
    /// the last check's reading and its writing.
    #[test]
    fn an_earlier_end_is_not_overwritten() {
        let f = fixture();
        let end = 300 * SECOND;
        let refused = Err(Error::Unauthenticated);
        let ended = "SELECT count(*) FROM task_audit WHERE event='end'";
        f.at(0, 0);
        let task = f.try_issue(300).unwrap();
        let access = f
            .authority
            .status_access(&Key::from_token(&task.token).unwrap())
            .unwrap();
        f.authority
            .revoke_task(&f.owner, &f.tenant, &task.id)
            .unwrap();
        f.at(end, end as u64);
        assert_eq!(f.authority.recheck_status(&access), refused);
        // The write that follows a reading from before the revocation.
        let late = f
            .authority
            .write(|db| Authority::end_expired(db, 1, WALL + end));
        assert_eq!(late, Ok(()));
        assert_eq!(f.ends(), ["revoked"]);
        assert_eq!(f.value(ended), 1);

        // The same with another connection that has revoked but not yet committed.
        let access = f.authority.status_access(&f.issue(300)).unwrap();
        f.at(end, end as u64);
        let other = Authority::open(&f.dir, false).unwrap();
        let sql = |sql: &str| other.db().unwrap().execute_batch(sql).unwrap();
        sql("BEGIN IMMEDIATE;
             UPDATE agent_tasks SET ended_ns=1, ended_reason='revoked', ended_by=1 WHERE id=2;");
        std::thread::scope(|s| {
            let check = s.spawn(|| f.authority.recheck_status(&access));
            std::thread::sleep(Duration::from_millis(30));
            sql("COMMIT");
            // On a slow machine the wait for the lock may have run out.
            let result = check.join().unwrap();
            assert!([refused, Err(Error::Unavailable)].contains(&result));
        });
        assert_eq!(f.authority.recheck_status(&access), refused);
        assert_eq!(f.ends(), ["revoked", "revoked"]);
        assert_eq!(f.value(ended), 2);
    }

    /// A new process does not know how long earlier tasks have run, so it ends them,
    /// each with a record, or fails. It changes nothing if there are none.
    #[test]
    fn a_new_process_ends_earlier_tasks() {
        let f = fixture();
        let task = f.issue(300);
        let next = Authority::open(&f.dir, false).unwrap();
        let at = *f.authority.test_now.lock().unwrap();
        *next.test_now.lock().unwrap() = at;
        let batch = |sql: &str| f.authority.db().unwrap().execute_batch(sql).unwrap();
        batch(
            "CREATE TRIGGER broken BEFORE INSERT ON task_audit
                 BEGIN SELECT RAISE(ABORT,'injected'); END;",
        );
        assert_eq!(next.end_earlier_tasks(), Err(Error::Internal));
        assert_eq!(f.ends(), ["live"]);
        batch("DROP TRIGGER broken");
        next.end_earlier_tasks().unwrap();
        assert_eq!(f.ends(), ["expired"]);
        assert_eq!(
            next.status_access(&task).err(),
            Some(Error::Unauthenticated)
        );
        assert!(!f.works(&task));
        let recorded = "SELECT count(*) FROM task_audit WHERE event='end' AND reason='expired'
            AND actor_id IS NULL";
        assert_eq!(f.value(recorded), 1);
        // Nothing to end takes no write lock.
        batch("BEGIN IMMEDIATE");
        assert_eq!(next.end_earlier_tasks(), Ok(()));
        batch("COMMIT");
        assert_eq!(f.value(recorded), 1);
    }
    /// A private state directory, removed at the end.
    struct Dir(PathBuf);

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// An installation whose first ticket was issued at the tests' time of issue.
    struct Pending {
        dir: Dir,
        authority: Authority,
    }

    const LIFETIME: i64 = 900 * SECOND;

    fn pending() -> Pending {
        let name = format!("observe-ticket-{}", random_hex::<8>().unwrap());
        let dir = Dir(std::env::temp_dir().join(name));
        DirBuilder::new().mode(0o700).create(&dir.0).unwrap();
        let authority = Authority::open(&dir.0, true).unwrap();
        let p = Pending { dir, authority };
        p.at(0, 0);
        p.authority.provision(&p.dir.0, false).unwrap();
        p
    }

    impl Pending {
        fn at(&self, wall: i64, elapsed: i64) {
            *self.authority.test_now.lock().unwrap() = Some(Ok(Now {
                wall_ns: WALL + wall,
                elapsed: ELAPSED + Duration::from_nanos(elapsed as u64),
            }));
        }

        fn domain(&self, name: Result<&'static str>) {
            *self.authority.test_domain.lock().unwrap() = Some(name);
        }

        fn ticket(&self) -> String {
            let raw = fs::read_to_string(self.dir.0.join("bootstrap.token")).unwrap();
            raw.trim().to_string()
        }

        /// Present the published ticket: `None` if it made an owner.
        fn redeem(&self) -> Option<Error> {
            let key = Key::from_token(&self.ticket()).unwrap();
            self.authority.bootstrap(&key).err()
        }

        fn recover(&self) -> Result<()> {
            self.authority.provision(&self.dir.0, true)
        }

        fn sql(&self, sql: &str) {
            self.authority.db().unwrap().execute_batch(sql).unwrap();
        }

        /// Each record as `event number reason`.
        fn audit(&self) -> Vec<String> {
            self.rows(
                "SELECT event||' '||COALESCE(ticket_no,'-')||' '||COALESCE(reason,'-')
                 FROM bootstrap_audit ORDER BY id",
            )
        }

        fn rows(&self, sql: &str) -> Vec<String> {
            let db = self.authority.db().unwrap();
            let mut stmt = db.prepare(sql).unwrap();
            let rows = stmt.query_map([], |r| r.get(0)).unwrap();
            rows.map(rusqlite::Result::unwrap).collect()
        }

        /// Everything that a refused operation must leave alone.
        fn state(&self) -> (Vec<String>, Vec<String>, String) {
            let meta = "SELECT quote(ticket)||quote(owner_digest)||quote(ticket_no)
                ||quote(ticket_wall_ns)||quote(ticket_elapsed_ns)||quote(ticket_clock)
                FROM meta";
            (self.rows(meta), self.audit(), self.ticket())
        }
    }

    const REFUSED: Option<Error> = Some(Error::Unauthenticated);

    /// Fifteen minutes on both clocks, exclusive, and the earlier one counts. A ticket
    /// that was found over stays so when the clocks are put back.
    #[test]
    fn a_ticket_lasts_fifteen_minutes() {
        for (wall, elapsed, usable) in [
            (0, 0, true),
            (LIFETIME - 1, LIFETIME - 1, true),
            (LIFETIME, 0, false),
            (0, LIFETIME, false),
            (LIFETIME, LIFETIME, false),
        ] {
            let p = pending();
            p.at(wall, elapsed);
            let refused = if usable { None } else { REFUSED };
            assert_eq!(p.redeem(), refused, "{wall} {elapsed}");
            let end = ["expire 1 lifetime", "redeem 1 -"][usable as usize];
            assert_eq!(p.audit(), ["issue 1 -", end]);
            let at = p.rows("SELECT ''||at_ns FROM bootstrap_audit ORDER BY id");
            assert_eq!(at, [WALL, WALL + wall].map(|at| at.to_string()));
            // Over or used, it is the same: refused without another record.
            p.at(0, 0);
            assert_eq!(p.redeem(), REFUSED);
            assert_eq!(p.audit().len(), 2);
            // `init` does not replace it, and recovery does, from its own time on.
            p.authority.provision(&p.dir.0, false).unwrap();
            assert_eq!(p.audit().len(), 2);
            assert_eq!(p.redeem(), REFUSED);
            p.at(2 * LIFETIME, 2 * LIFETIME);
            p.recover().unwrap();
            assert_eq!(p.audit()[2..], ["recover - -", "issue 2 -"]);
            p.at(3 * LIFETIME - 1, 3 * LIFETIME - 1);
            assert_eq!(p.redeem(), None);
        }
    }

    /// The elapsed time counts only on the clock that was read at the issue. The wall
    /// clock alone never makes a ticket usable.
    #[test]
    fn a_ticket_ends_with_its_clock() {
        // Another boot or time namespace, with everything else in order.
        let p = pending();
        p.domain(Ok("another"));
        p.at(1, 1);
        assert_eq!(p.redeem(), REFUSED);
        assert_eq!(p.audit(), ["issue 1 -", "expire 1 clock"]);
        *p.authority.test_domain.lock().unwrap() = None;
        assert_eq!(p.redeem(), REFUSED, "for good");
        // Less time than at the issue, though the boot has the same name.
        let p = pending();
        *p.authority.test_now.lock().unwrap() = Some(Ok(Now {
            wall_ns: WALL + 1,
            elapsed: ELAPSED - Duration::from_nanos(1),
        }));
        assert_eq!(p.redeem(), REFUSED);
        assert_eq!(p.audit(), ["issue 1 -", "expire 1 clock"]);
    }

    /// A wall clock before the issue refuses, but the ticket works once it is right.
    #[test]
    fn a_ticket_from_the_future_waits() {
        let p = pending();
        let before = p.state();
        p.at(-1, 1);
        assert_eq!(p.redeem(), REFUSED);
        assert_eq!(p.state(), before);
        p.at(0, 1);
        assert_eq!(p.redeem(), None);
        // Its time runs on meanwhile.
        let p = pending();
        p.at(-1, LIFETIME);
        assert_eq!(p.redeem(), REFUSED);
        assert_eq!(p.audit(), ["issue 1 -", "expire 1 lifetime"]);
    }

    /// If the time or its source cannot be read, no ticket is accepted or issued, and
    /// nothing changes. The same goes for an issue that was stored wrong.
    #[test]
    fn unknown_time_refuses_and_changes_nothing() {
        let p = pending();
        let before = p.state();
        let failed = Some(Error::Internal);
        for broken in ["clock", "domain"] {
            if broken == "clock" {
                *p.authority.test_now.lock().unwrap() = Some(Err(Error::Internal));
            } else {
                p.at(1, 1);
                p.domain(Err(Error::Internal));
            }
            assert_eq!(p.redeem(), failed, "{broken}");
            assert_eq!(p.recover().err(), failed, "{broken}");
            assert_eq!(p.state(), before, "{broken}");
        }
        // Nor does a first `init` leave anything usable behind.
        let empty = Dir(p.dir.0.with_extension("empty"));
        let authority = Authority::open(&empty.0, true).unwrap();
        *authority.test_domain.lock().unwrap() = Some(Err(Error::Internal));
        assert_eq!(authority.provision(&empty.0, false).err(), failed);
        assert!(!empty.0.join("bootstrap.token").exists());
        *authority.test_domain.lock().unwrap() = None;
        authority.provision(&empty.0, false).unwrap();

        *p.authority.test_domain.lock().unwrap() = None;
        for wrong in [
            "ticket_elapsed_ns=-1",
            "ticket_elapsed_ns='x'",
            "ticket_wall_ns=9223372036854775807",
            "ticket_wall_ns='x'",
            "ticket_no='x'",
        ] {
            let p = pending();
            p.sql(&format!("UPDATE meta SET {wrong}"));
            let before = p.state();
            p.at(1, 1);
            assert_eq!(p.redeem(), failed, "{wrong}");
            assert_eq!(p.state(), before, "{wrong}");
        }
        for column in ["no", "wall_ns", "elapsed_ns", "clock"] {
            let undated = format!("UPDATE meta SET ticket_{column}=NULL");
            assert!(p.authority.db().unwrap().execute(&undated, []).is_err());
        }
    }

    /// Whatever cannot be recorded does not happen, whichever record fails.
    #[test]
    fn a_ticket_changes_only_with_its_record() {
        let p = pending();
        let break_audit = |event: &str| {
            p.sql(&format!(
                "CREATE TRIGGER broken BEFORE INSERT ON bootstrap_audit WHEN NEW.event='{event}'
                     BEGIN SELECT RAISE(ABORT,'injected'); END;"
            ))
        };
        let failed = Some(Error::Internal);
        let before = p.state();
        for event in ["recover", "replace", "issue"] {
            break_audit(event);
            assert_eq!(p.recover().err(), failed, "{event}");
            assert_eq!(p.state(), before, "{event}");
            p.sql("DROP TRIGGER broken");
        }
        break_audit("redeem");
        assert_eq!(p.redeem(), failed);
        assert_eq!(p.state(), before);
        assert!(p.rows("SELECT name FROM principals").is_empty());
        p.sql("DROP TRIGGER broken");
        break_audit("expire");
        p.at(0, LIFETIME);
        assert_eq!(p.redeem(), failed);
        assert_eq!(p.state(), before);
        p.sql("DROP TRIGGER broken");
        assert_eq!(p.redeem(), REFUSED);
        assert_eq!(p.audit(), ["issue 1 -", "expire 1 lifetime"]);
        for refused in [
            "DELETE FROM bootstrap_audit",
            "UPDATE bootstrap_audit SET at_ns=0",
        ] {
            assert!(p.authority.db().unwrap().execute(refused, []).is_err());
        }
    }
    /// If the new ticket cannot be published, nothing changes. If it was, but the
    /// commit fails, it is unusable and so says the state. Running it again helps.
    #[test]
    fn an_uncertain_publication_can_be_repeated() {
        let p = pending();
        let (meta, audit, first) = p.state();
        let published = p.dir.0.join("bootstrap.token");
        fs::remove_file(&published).unwrap();
        DirBuilder::new().create(&published).unwrap();
        assert!(p.recover().is_err());
        fs::remove_dir(&published).unwrap();
        fs::write(&published, &first).unwrap();
        assert_eq!(p.state(), (meta.clone(), audit.clone(), first.clone()));

        p.sql(
            "CREATE TABLE doubt(x REFERENCES principals(id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER doubt AFTER INSERT ON bootstrap_audit
                 BEGIN INSERT INTO doubt VALUES(999); END;",
        );
        assert!(p.recover().is_err());
        let state = p.state();
        assert_ne!(state.2, first, "published before the commit");
        assert_eq!((state.0, state.1), (meta, audit));
        assert_eq!(p.redeem(), REFUSED);
        p.sql("DROP TRIGGER doubt; DROP TABLE doubt;");
        p.recover().unwrap();
        assert_eq!(p.redeem(), None);
        let expected = [
            "issue 1 -",
            "recover - -",
            "replace 1 -",
            "issue 2 -",
            "redeem 2 -",
        ];
        assert_eq!(p.audit(), expected);
    }

    /// A status read by a service account is decided again before it is released, on
    /// whatever its credential rests on.
    #[test]
    fn a_status_read_by_a_service_account_is_checked_again() {
        let disable = |f: &Fixture| {
            assert!(f
                .authority
                .allow_service_account_disable(&f.dir, &f.tenant)
                .unwrap());
            let account = f.authority.tenant_principals(
                &f.owner,
                &f.tenant,
                PrincipalKind::ServiceAccount,
                "",
            );
            let (revision, page) = account.unwrap();
            let id = &page.items[0].id;
            let kind = PrincipalKind::ServiceAccount;
            f.authority
                .write(|db| Authority::disable(db, &f.owner, &f.tenant, kind, id, revision))
                .unwrap();
        };
        let sql = |f: &Fixture, sql: &str| f.authority.db().unwrap().execute_batch(sql).unwrap();
        for (what, expected) in [
            ("nothing", Ok(())),
            ("disable", Err(Error::Unauthenticated)),
            ("revoke", Err(Error::Unauthenticated)),
            ("withdraw", Err(Error::Denied)),
        ] {
            let f = fixture();
            let spec = CredentialConfig {
                service: "svc".into(),
                permissions: vec![Action::IngestLogs],
            };
            let issued = f.authority.issue(&f.owner, "alpha", spec).unwrap();
            let key = Key::from_token(&issued.token).unwrap();
            let access = f.authority.status_access(&key).unwrap();
            match what {
                "disable" => disable(&f),
                "revoke" => drop(f.authority.revoke(&f.owner, "alpha", &issued.id).unwrap()),
                "withdraw" => sql(
                    &f,
                    "DELETE FROM grants WHERE action='read' AND principal_id=
                         (SELECT id FROM principals WHERE kind='service_account')",
                ),
                _ => (),
            }
            assert_eq!(f.authority.recheck_status(&access), expected, "{what}");
        }
    }

    /// So is one by a member, whatever ended its access.
    #[test]
    fn a_status_read_by_a_member_is_checked_again() {
        for (what, expected) in [
            ("nothing", Ok(())),
            ("withdraw", Err(Error::Denied)),
            ("replace", Err(Error::Unauthenticated)),
            ("revoke", Err(Error::Unauthenticated)),
            ("disable", Err(Error::Unauthenticated)),
        ] {
            let f = fixture();
            let (a, owner, tenant) = (&f.authority, &f.owner, &f.tenant);
            let now = || f.value("SELECT policy_version FROM tenants");
            assert!(a.allow_member_management(&f.dir, tenant).unwrap());
            let spec = MemberConfig {
                name: "ann".into(),
                expected_revision: now(),
            };
            let ann = a.create_member(owner, tenant, spec).unwrap();
            let (key, id) = (Key::from_token(&ann.token).unwrap(), ann.member.account.id);
            assert_eq!(a.status_access(&key).err(), Some(Error::Denied));
            let change = |body: &str| {
                let body = body.replace("NOW", &now().to_string());
                let change: GrantChange = serde_json::from_str(&body).unwrap();
                a.change_member_grants(owner, tenant, &id, &change).unwrap();
            };
            change(r#"{"expected_revision":NOW,"add":["read_status"]}"#);
            let access = a.status_access(&key).unwrap();
            match what {
                "withdraw" => change(r#"{"expected_revision":NOW,"remove":["read_status"]}"#),
                "replace" => drop(a.replace_member_token(owner, tenant, &id, now()).unwrap()),
                "revoke" => drop(a.revoke_member(owner, tenant, &id, now()).unwrap()),
                "disable" => a
                    .db()
                    .unwrap()
                    .execute_batch("UPDATE principals SET disabled_at=1 WHERE name='ann'")
                    .unwrap(),
                _ => (),
            }
            assert_eq!(a.recheck_status(&access), expected, "{what}");
        }
    }

    /// The result is handed over while no change of the authority is possible, neither in
    /// this process nor in another.
    #[test]
    fn log_metadata_is_released_with_the_authority_locked() {
        use std::future::Future;
        use std::sync::atomic::{AtomicU32, Ordering};
        use std::task::{Context, Poll, Wake, Waker};

        /// Looks at the authority at the moment the result arrives.
        struct Look {
            authority: Arc<Authority>,
            file: PathBuf,
            looked: AtomicU32,
        }
        impl Look {
            fn changeable(&self) -> [bool; 2] {
                let other = Connection::open(&self.file).unwrap();
                other.busy_timeout(Duration::ZERO).unwrap();
                let change = other.execute("UPDATE tenants SET capture=capture", []);
                [self.authority.db.try_lock().is_ok(), change.is_ok()]
            }
        }
        impl Wake for Look {
            fn wake(self: Arc<Self>) {
                assert_eq!(self.changeable(), [false, false]);
                self.looked.fetch_add(1, Ordering::SeqCst);
            }
        }

        let mut f = fixture();
        let account = {
            let a = &f.authority;
            let now = || f.value("SELECT policy_version FROM tenants");
            assert!(a.allow_log_metadata_reads(&f.dir, &f.tenant).unwrap());
            let spec = ServiceAccountConfig { name: "svc".into() };
            let created = a.create_service_account(&f.owner, &f.tenant, spec);
            let account = created.unwrap().account.id;
            let change = GrantChange {
                expected_revision: now(),
                add: vec![AccountPermission::ReadLogMetadata],
                remove: vec![],
            };
            a.write(|db| Authority::change_grants(db, &f.owner, &f.tenant, &account, &change))
                .unwrap();
            a.issue_log_reader(&f.owner, &f.tenant, &account, now())
                .unwrap()
        };
        let key = Key::from_token(&account.credential.token).unwrap();
        // The fixture removes its directory at the end, so only the authority moves.
        let spare = Authority::open(&f.dir, false).unwrap();
        let authority = Arc::new(std::mem::replace(&mut f.authority, spare));
        let look = Arc::new(Look {
            authority: authority.clone(),
            file: f.dir.join("authority.sqlite"),
            looked: AtomicU32::new(0),
        });
        let access = authority.log_metadata_access(&key).unwrap();
        authority.recheck_log_metadata(&access).unwrap();
        assert_eq!(look.changeable(), [true, true], "nothing is held between");

        let (to, mut result) = tokio::sync::oneshot::channel();
        let waker = Waker::from(look.clone());
        let mut context = Context::from_waker(&waker);
        assert!(std::pin::Pin::new(&mut result)
            .poll(&mut context)
            .is_pending());
        authority.release_log_metadata(&access, 7, to).unwrap();
        assert_eq!(look.looked.load(Ordering::SeqCst), 1);
        let arrived = std::pin::Pin::new(&mut result).poll(&mut context);
        assert_eq!(arrived, Poll::Ready(Ok(7)));
        assert_eq!(look.changeable(), [true, true]);
    }

    /// So is one by an agent, whose task ended with it.
    #[test]
    fn a_status_read_by_a_disabled_agent_is_withheld() {
        let f = fixture();
        f.at(0, 0);
        let task = f.try_issue(60).unwrap();
        let access = f
            .authority
            .status_access(&Key::from_token(&task.token).unwrap());
        let access = access.unwrap();
        assert!(f.authority.allow_agent_disable(&f.dir, &f.tenant).unwrap());
        let now = f.value("SELECT policy_version FROM tenants");
        f.authority
            .disable_agent(&f.owner, &f.tenant, &f.agent, now)
            .unwrap();
        let refused = Err(Error::Unauthenticated);
        assert_eq!(f.authority.recheck_status(&access), refused);
        let ended = "SELECT count(*) FROM agent_tasks WHERE ended_reason='disabled'";
        assert_eq!(f.value(ended), 1);
        assert_eq!(f.try_issue(60).err(), Some(Error::Conflict));
    }
}
