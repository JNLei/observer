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
//! an installation-wide human (so far only the first owner), or a service account
//! or agent belonging to one tenant; every credential acts for a service account.
//! Agents are only identities so far: nothing can act as one or grant it anything.
//!
//! Decisions: each needs an explicit grant binding principal, tenant, action and
//! resource, read together with the current credential and principal state in one
//! statement or transaction. Nothing is cached and there is no owner bypass. A
//! credential's P1 permissions only narrow what its principal was granted.

use crate::{now_ns, Error, Result};
use hyper::header::{HeaderMap, AUTHORIZATION};
use observer_ingest_log::SqliteLog;
use rusqlite::{
    params, Connection, ErrorCode, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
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
        }
    }

    /// SQL: whether [`ACTIVE_CREDENTIAL`] row `c` may use this permission, i.e.
    /// its principal holds the grant and the credential's own scope includes it.
    /// P1 let every credential read its tenant's status, and none manage.
    fn allowed_sql(self) -> String {
        let scope = match self {
            Self::IngestLogs => "c.ingest_logs",
            Self::IngestSpans => "c.ingest_spans",
            Self::ReadStatus => "1",
            Self::CreateTenant
            | Self::IssueCredential
            | Self::RevokeCredential
            | Self::DiscoverTenant
            | Self::DiscoverServiceAccounts
            | Self::ChangeGrants => "0",
        };
        let (action, resource) = self.parts();
        format!(
            "({scope} AND EXISTS(SELECT 1 FROM grants g WHERE g.principal_id=p.id
                AND g.tenant_id=t.id AND g.action='{action}' AND g.resource='{resource}'))"
        )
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

/// What a [`GrantChange`] can add or remove: only what a service account's
/// credentials can use, never a management permission.
#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum AccountPermission {
    IngestLogs,
    IngestSpans,
    ReadStatus,
}

impl AccountPermission {
    const ALL: [Self; 3] = [Self::IngestLogs, Self::IngestSpans, Self::ReadStatus];
}

impl From<AccountPermission> for Permission {
    fn from(permission: AccountPermission) -> Self {
        match permission {
            AccountPermission::IngestLogs => Self::IngestLogs,
            AccountPermission::IngestSpans => Self::IngestSpans,
            AccountPermission::ReadStatus => Self::ReadStatus,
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

/// A service account's grants, and the policy revision they were read at.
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
    /// The local operator, who is not a principal.
    Operator,
}

impl By {
    fn parts(self) -> (&'static str, Option<i64>) {
        match self {
            Self::TenantCreation(actor) => ("create_tenant", Some(actor)),
            Self::FirstIssue(actor) => ("issue_credential", Some(actor)),
            Self::GrantChange(actor) => ("change_grants", Some(actor)),
            Self::Operator => ("operator", None),
        }
    }
}

/// A service account named by a caller that may change its grants.
struct PolicyTarget {
    manager: i64,
    tenant: i64,
    account: i64,
    disabled: bool,
    revision: i64,
}

/// SQL: credentials that may act at all. Neither the credential nor its service
/// account is withdrawn, and both belong to the same tenant.
const ACTIVE_CREDENTIAL: &str = "credentials c JOIN tenants t ON t.id=c.tenant_id
    JOIN principals p ON p.id=c.principal_id AND p.tenant_id=c.tenant_id
        AND p.kind='service_account' AND p.disabled_at IS NULL AND c.revoked_ns IS NULL";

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
pub(crate) struct ServiceAccountEntry {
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
pub(crate) struct CreatedServiceAccount {
    #[serde(flatten)]
    pub account: ServiceAccountEntry,
    pub policy_revision: i64,
}

/// An agent's identity. It carries no right.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Agent {
    /// Opaque public id.
    pub id: String,
    /// Label, unique among the tenant's agents.
    pub name: String,
    pub disabled: bool,
}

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
const FORMAT: i64 = 6;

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

/// Format 5 to 6: agents, and names unique per tenant and kind, so that an agent
/// and a service account may share one. No row changes.
///
/// SQLite can change neither constraint in place, and other tables refer to this
/// one. So their foreign keys are checked at COMMIT instead, and the rows go back
/// into a table of the same name, which settles them. Both steps look up what refers
/// to each principal: `grants_binding` serves `grants`, and temporary indexes the
/// rest. The highest key ever given is kept, so that none is given twice. Dropping
/// the old table fires no trigger. Older binaries tell principals apart by name alone and are stopped.
///
/// Not released yet: see "Agents" in `docs/implementation/otlp-intake.md`.
const UPGRADE_6: &str = r#"
PRAGMA defer_foreign_keys=ON;
CREATE INDEX upgrade_credentials ON credentials(principal_id);
CREATE INDEX upgrade_audit_actor ON grant_audit(actor_id);
CREATE INDEX upgrade_audit_principal ON grant_audit(principal_id);
CREATE TABLE principals_old AS SELECT * FROM principals;
CREATE TABLE principals_sequence AS SELECT seq FROM sqlite_sequence WHERE name='principals';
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
DELETE FROM sqlite_sequence WHERE name='principals';
INSERT INTO sqlite_sequence(name,seq) SELECT 'principals',seq FROM principals_sequence;
DROP TABLE principals_sequence;
DROP TABLE principals_old;
DROP INDEX upgrade_credentials;
DROP INDEX upgrade_audit_actor;
DROP INDEX upgrade_audit_principal;
CREATE UNIQUE INDEX principals_first_owner ON principals(first_owner) WHERE first_owner=1;
CREATE INDEX principals_page ON principals(tenant_id, kind, public_id);
CREATE TRIGGER policy_principal AFTER UPDATE ON principals WHEN NEW.tenant_id IS NOT NULL
    BEGIN UPDATE tenants SET policy_version=policy_version+1 WHERE id=NEW.tenant_id; END;
PRAGMA user_version=6;
"#;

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
    if from < 6 {
        tx.execute_batch(UPGRADE_6)?;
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

pub struct Authority(Mutex<Connection>);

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
        Ok(Self(Mutex::new(db)))
    }

    fn db(&self) -> Result<MutexGuard<'_, Connection>> {
        self.0.lock().map_err(|_| Error::Internal)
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
        tx.execute(
            "INSERT INTO meta(slot,ticket,owner_digest) VALUES(1,?1,NULL)
             ON CONFLICT(slot) DO UPDATE SET ticket=excluded.ticket,owner_digest=NULL",
            [Key::from_secret(ticket.token.as_bytes()).0.as_slice()],
        )
        .map_err(|_| Error::Internal)?;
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
        let added = Self::grant(&tx, By::Operator, owner, tenant, Permission::ChangeGrants)?;
        tx.commit()?;
        Ok(added)
    }

    /// Consume the bootstrap ticket and mint the owner credential. The first
    /// use also creates the owner principal; after recovery it is reused.
    pub fn bootstrap(&self, key: &Key) -> Result<Credential> {
        let token = random_hex::<32>()?;
        let mut db = self.db()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let count = tx
            .execute(
                "UPDATE meta SET ticket=NULL,owner_digest=?1 WHERE slot=1 AND ticket=?2",
                params![
                    Key::from_secret(token.as_bytes()).0.as_slice(),
                    key.0.as_slice()
                ],
            )
            .map_err(|_| Error::Internal)?;
        if count != 1 {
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

    /// The service accounts after public id `after` of the tenant with public id
    /// `tenant`, and that tenant's policy revision. Like [`Self::managed_tenant`],
    /// a tenant without the grant looks exactly like one that does not exist.
    pub(crate) fn service_accounts(
        &self,
        key: &Key,
        tenant: &str,
        after: &str,
    ) -> Result<(i64, Page<ServiceAccountEntry>)> {
        self.read(|db| {
            let manager = Self::manager(db, key)?;
            let (tenant, revision) =
                Self::tenant_by_id(db, manager, tenant, Permission::DiscoverServiceAccounts)?;
            let mut stmt = db.prepare(
                "SELECT public_id, name, disabled_at IS NOT NULL FROM principals
                 WHERE tenant_id=?1 AND kind='service_account' AND public_id > ?2
                 ORDER BY public_id LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![tenant, after, PAGE as i64 + 1], |r| {
                Ok(ServiceAccountEntry {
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
    ) -> Result<CreatedServiceAccount> {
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
            let policy_revision = Self::advance(db, tenant)?;
            Ok(CreatedServiceAccount {
                account: ServiceAccountEntry {
                    id,
                    name: spec.name,
                    state: "active",
                },
                policy_revision,
            })
        })
    }

    /// Advance a tenant's policy revision for a new principal. The triggers cover
    /// one only through its credential.
    fn advance(db: &Connection, tenant: i64) -> Result<i64> {
        Ok(db.query_row(
            "UPDATE tenants SET policy_version=policy_version+1 WHERE id=?1
             RETURNING policy_version",
            [tenant],
            |r| r.get(0),
        )?)
    }

    /// Create an agent in the tenant with public id `tenant`. It is an identity
    /// only: no credential can act for it and nothing grants it anything.
    ///
    /// Makes no authorization decision, so no route may call it: who may create
    /// agents is not decided.
    #[doc(hidden)]
    pub fn create_agent(&self, tenant: &str, name: &str) -> Result<Agent> {
        if !name_ok(name) {
            return Err(Error::Invalid);
        }
        self.write(|db| {
            let tenant: i64 = db
                .query_row("SELECT id FROM tenants WHERE public_id=?1", [tenant], |r| {
                    r.get(0)
                })
                .optional()?
                .ok_or(Error::Missing)?;
            let id = random_hex::<16>()?;
            let created = db.execute(
                "INSERT INTO principals(public_id,kind,tenant_id,name)
                 VALUES(?1,'agent',?2,?3) ON CONFLICT(tenant_id,kind,name) DO NOTHING",
                params![id, tenant, name],
            )?;
            if created == 0 {
                return Err(Error::Conflict);
            }
            Self::advance(db, tenant)?;
            Ok(Agent {
                id,
                name: name.to_owned(),
                disabled: false,
            })
        })
    }

    /// The agent with public id `agent` in the tenant with public id `tenant`.
    /// Principals of another tenant or kind look like missing ones. Makes no
    /// authorization decision either.
    #[doc(hidden)]
    pub fn agent(&self, tenant: &str, agent: &str) -> Result<Agent> {
        self.read(|db| {
            db.query_row(
                "SELECT p.public_id, p.name, p.disabled_at IS NOT NULL
                 FROM principals p JOIN tenants t ON t.id=p.tenant_id
                 WHERE t.public_id=?1 AND p.public_id=?2 AND p.kind='agent'",
                params![tenant, agent],
                |r| {
                    Ok(Agent {
                        id: r.get(0)?,
                        name: r.get(1)?,
                        disabled: r.get(2)?,
                    })
                },
            )
            .optional()?
            .ok_or(Error::Missing)
        })
    }

    /// Issue a replacement for the credential with public id `credential`: the same
    /// service account and scope, under a new id and token. No grant changes, so
    /// a permission withdrawn from the account stays withdrawn. The original keeps
    /// working until [`Self::revoke`], which would hold its undelivered batches.
    ///
    /// Needs the right to issue and to revoke, as finishing a rotation takes both.
    /// A revoked credential or one of a disabled account is refused.
    pub(crate) fn rotate(&self, key: &Key, tenant: &str, credential: &str) -> Result<Credential> {
        self.write(|db| {
            let manager = Self::manager(db, key)?;
            let (tenant_id, _) =
                Self::tenant_by_id(db, manager, tenant, Permission::IssueCredential)?;
            Self::tenant_by_id(db, manager, tenant, Permission::RevokeCredential)?;
            let (original, active): (i64, bool) = db
                .query_row(
                    &format!(
                        "SELECT o.id, EXISTS(SELECT 1 FROM {ACTIVE_CREDENTIAL} WHERE c.id=o.id)
                         FROM credentials o WHERE o.public_id=?1 AND o.tenant_id=?2"
                    ),
                    params![credential, tenant_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?
                .ok_or(Error::Missing)?;
            if !active {
                return Err(Error::Conflict);
            }
            let id = random_hex::<16>()?;
            let token = random_hex::<32>()?;
            db.execute(
                "INSERT INTO credentials(public_id,digest,tenant_id,service,ingest_logs,ingest_spans,policy_version,principal_id)
                 SELECT ?1,?2,c.tenant_id,c.service,c.ingest_logs,c.ingest_spans,t.policy_version,c.principal_id
                 FROM credentials c JOIN tenants t ON t.id=c.tenant_id WHERE c.id=?3",
                params![id, Key::from_secret(token.as_bytes()).0.as_slice(), original],
            )?;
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
                    account: r.get(0)?,
                    disabled: r.get(1)?,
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
            let mut grants = Vec::new();
            for permission in AccountPermission::ALL {
                if Self::granted(db, target.account, Some(target.tenant), permission.into())? {
                    grants.push(permission);
                }
            }
            Ok(AccountGrants {
                policy_revision: target.revision,
                state: if target.disabled {
                    "disabled"
                } else {
                    "active"
                },
                grants,
            })
        })
    }

    /// Decide whether `key` may make `change`, and to what. A stale revision or a
    /// disabled account is a conflict.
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
        if target.disabled || target.revision != change.expected_revision {
            return Err(Error::Conflict);
        }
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
        let by = By::GrantChange(target.manager);
        for permission in &change.remove {
            if !Self::withdraw(db, by, target.account, target.tenant, (*permission).into())? {
                return Err(Error::Conflict);
            }
        }
        for permission in &change.add {
            if !Self::grant(db, by, target.account, target.tenant, (*permission).into())? {
                return Err(Error::Conflict);
            }
        }
        // The grant triggers advanced it.
        Ok(db.query_row(
            "SELECT policy_version FROM tenants WHERE id=?1",
            [target.tenant],
            |r| r.get(0),
        )?)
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
        let credential: i64 = tx
            .query_row(
                "SELECT id FROM credentials WHERE public_id=?1 AND tenant_id=?2",
                params![id, tenant_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(Error::Missing)?;
        // Idempotent: only set `revoked_ns` once, so a retried revoke (e.g. a
        // crash between revoke and hold) never overwrites the original
        // revocation time.
        tx.execute(
            "UPDATE credentials SET revoked_ns=?2 WHERE id=?1 AND revoked_ns IS NULL",
            params![credential, now_ns()],
        )?;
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
