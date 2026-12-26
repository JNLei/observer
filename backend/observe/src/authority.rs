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
    sync::{Mutex, MutexGuard},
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

/// Ingest permission. Query actions are deferred to I4/I6.
#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    IngestLogs,
    IngestSpans,
}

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
}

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
            return Ok(());
        }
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
            "INSERT OR REPLACE INTO meta(slot,ticket,owner) VALUES(1,?1,NULL)",
            [Key::from_secret(ticket.token.as_bytes()).0.as_slice()],
        )
        .map_err(|_| Error::Internal)?;
        // Publish the private ticket before committing its hash.
        ticket.publish(dir)?;
        tx.commit().map_err(|_| Error::Internal)?;
        Ok(())
    }

    /// Consume the bootstrap ticket and mint the owner credential.
    pub fn bootstrap(&self, key: &Key) -> Result<Credential> {
        let token = random_hex::<32>()?;
        let count = self
            .db()?
            .execute(
                "UPDATE meta SET ticket=NULL,owner=?1 WHERE slot=1 AND ticket=?2",
                params![
                    Key::from_secret(token.as_bytes()).0.as_slice(),
                    key.0.as_slice()
                ],
            )
            .map_err(|_| Error::Internal)?;
        if count != 1 {
            return Err(Error::Unauthenticated);
        }
        Ok(Credential {
            id: "owner".into(),
            token,
        })
    }

    fn require_owner(db: &Connection, key: &Key) -> Result<()> {
        let owner: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM meta WHERE owner=?1)",
                [key.0.as_slice()],
                |r| r.get(0),
            )
            .map_err(|_| Error::Internal)?;
        if owner {
            Ok(())
        } else {
            Err(Error::Denied)
        }
    }

    pub fn owner(&self, key: &Key) -> Result<()> {
        let db = self.db()?;
        Self::require_owner(&db, key)
    }

    pub fn create_tenant(&self, key: &Key, spec: TenantConfig) -> Result<()> {
        let mut db = self.db()?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::Internal)?;
        Self::require_owner(&tx, key)?;
        if !name_ok(&spec.tenant) {
            return Err(Error::Invalid);
        }
        let changed = tx
            .execute(
                "INSERT INTO tenants(name,capture,policy_version) VALUES(?1,?2,1)
                 ON CONFLICT(name) DO NOTHING",
                params![spec.tenant, spec.capture == Capture::Full],
            )
            .map_err(|_| Error::Internal)?;
        if changed == 0 {
            return Err(Error::Conflict);
        }
        tx.commit().map_err(|_| Error::Internal)?;
        Ok(())
    }

    pub fn issue(&self, key: &Key, tenant: &str, spec: CredentialConfig) -> Result<Credential> {
        let mut db = self.db()?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::Internal)?;
        Self::require_owner(&tx, key)?;
        if !name_ok(&spec.service)
            || spec.permissions.is_empty()
            || spec.permissions.len() > 2
            || (spec.permissions.len() == 2 && spec.permissions[0] == spec.permissions[1])
        {
            return Err(Error::Invalid);
        }
        let id = random_hex::<16>()?;
        let token = random_hex::<32>()?;
        let changed = tx
            .execute(
                "INSERT INTO credentials(public_id,digest,tenant_id,service,ingest_logs,ingest_spans,policy_version)
                 SELECT ?1,?2,id,?3,?4,?5,t.policy_version FROM tenants t WHERE t.name=?6",
                params![
                    id,
                    Key::from_secret(token.as_bytes()).0.as_slice(),
                    spec.service,
                    spec.permissions.contains(&Action::IngestLogs),
                    spec.permissions.contains(&Action::IngestSpans),
                    tenant
                ],
            )
            .map_err(|_| Error::Internal)?;
        if changed == 0 {
            return Err(Error::Missing);
        }
        tx.commit().map_err(|_| Error::Internal)?;
        Ok(Credential { id, token })
    }

    /// Resolve a tenant name and public credential id to their numeric
    /// ingest-log keys. Used by revocation to target the right rows.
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

    /// Revoke a credential. Durable: sets `revoked_at` (never deletes the row),
    /// so already-committed batches stay attributable. The caller then marks
    /// the credential's committed batches with a position-free authority hold
    /// (`SqliteLog::hold_authority`) so they are preserved but never delivered.
    pub fn revoke(&self, key: &Key, tenant: &str, id: &str) -> Result<()> {
        let mut db = self.db()?;
        let tx = db
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(|_| Error::Internal)?;
        Self::require_owner(&tx, key)?;
        // Idempotent: only set `revoked_at` once, so a retried revoke (e.g. a
        // crash between revoke and hold) never overwrites the original
        // revocation time and a missing credential still errors.
        let exists: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM credentials
                    WHERE public_id=?2 AND tenant_id=(SELECT id FROM tenants WHERE name=?1))",
                params![tenant, id],
                |r| r.get(0),
            )
            .map_err(|_| Error::Internal)?;
        if !exists {
            return Err(Error::Missing);
        }
        tx.execute(
            "UPDATE credentials SET revoked_at=?3 WHERE public_id=?2
                AND tenant_id=(SELECT id FROM tenants WHERE name=?1)
                AND revoked_at IS NULL",
            params![tenant, id, now_ns()],
        )
        .map_err(|_| Error::Internal)?;
        tx.commit().map_err(|_| Error::Internal)?;
        Ok(())
    }

    /// Recheck a committed batch's credential before dispatch (I3b sink
    /// consumer). The consumer has only the numeric ids stored on the batch,
    /// not a bearer, so this returns whether that credential is still active
    /// (present and not revoked). Never trusts anything client-supplied.
    pub fn credential_active(&self, tenant: u64, credential: u64) -> Result<bool> {
        let db = self.db()?;
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM credentials WHERE id=?1 AND tenant_id=?2 AND revoked_at IS NULL)",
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

    /// All revoked credentials as `(tenant_id, credential_id)` pairs, for
    /// hold reconciliation on reopen.
    pub fn revoked_credentials(&self) -> Result<Vec<(u64, u64)>> {
        let db = self.db()?;
        let mut stmt = db
            .prepare("SELECT tenant_id, id FROM credentials WHERE revoked_at IS NOT NULL")
            .map_err(|_| Error::Internal)?;
        let rows = stmt
            .query_map([], |r| {
                Ok((r.get::<_, i64>(0)? as u64, r.get::<_, i64>(1)? as u64))
            })
            .map_err(|_| Error::Internal)?;
        rows.collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|_| Error::Internal)
    }

    /// Authorize an ingest action and produce the trusted grant. Default-deny:
    /// unknown digest, revoked credential, tenant mismatch or missing action
    /// all fail.
    pub fn authorize(&self, key: &Key, action: Action) -> Result<Grant> {
        let db = self.db()?;
        let (grant, ingest_logs, ingest_spans) = db
            .query_row(
                "SELECT c.id AS credential_id, c.public_id, c.tenant_id AS tenant_id,
                        c.service, t.capture, t.policy_version, c.ingest_logs, c.ingest_spans
                 FROM credentials c JOIN tenants t ON t.id = c.tenant_id
                 WHERE c.digest = ?1 AND c.revoked_at IS NULL",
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
                        row.get::<_, bool>("ingest_logs")?,
                        row.get::<_, bool>("ingest_spans")?,
                    ))
                },
            )
            .optional()
            .map_err(|_| Error::Internal)?
            .ok_or(Error::Unauthenticated)?;
        let permitted = match action {
            Action::IngestLogs => ingest_logs,
            Action::IngestSpans => ingest_spans,
        };
        if !permitted {
            return Err(Error::Denied);
        }
        Ok(grant)
    }

    /// Authorize the status read for any **active** credential (C15). The
    /// tenant comes only from this grant, never from a request parameter, so a
    /// credential can only ever read its own tenant's status. Default-deny:
    /// unknown digest, revoked credential, malformed key or any cross-tenant
    /// selector all fail. There is no owner or admin exception.
    pub fn authorize_status(&self, key: &Key) -> Result<Grant> {
        let db = self.db()?;
        db.query_row(
            "SELECT c.id AS credential_id, c.public_id, c.tenant_id AS tenant_id,
                    c.service, t.capture, t.policy_version
             FROM credentials c JOIN tenants t ON t.id = c.tenant_id
             WHERE c.digest = ?1 AND c.revoked_at IS NULL",
            [key.0.as_slice()],
            |row| {
                Ok(Grant {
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
                })
            },
        )
        .optional()
        .map_err(|_| Error::Internal)?
        .ok_or(Error::Unauthenticated)
    }
}

/// Pre-commit revocation recheck (I2 seam). Called by the log writer inside
/// its group transaction, immediately before COMMIT, while it holds the shared
/// commit barrier. Lock order is barrier -> authority everywhere, so this can
/// never deadlock with [`Authority::revoke`]'s authority -> barrier order.
impl observer_ingest_log::CommitGuard for Authority {
    fn allow(
        &self,
        tenant: observer_ingest_log::TenantId,
        credential: observer_ingest_log::CredentialId,
    ) -> observer_ingest_log::Result<bool> {
        use observer_ingest_log::{Error as LogError, ErrorKind};
        let db = self
            .db()
            .map_err(|_| LogError::new(ErrorKind::Io, "authority lock poisoned"))?;
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM credentials WHERE id=?1 AND tenant_id=?2 AND revoked_at IS NULL)",
            params![credential as i64, tenant as i64],
            |r| r.get(0),
        )
        .map_err(|e| LogError::new(ErrorKind::Io, format!("authority recheck: {e}")))
    }
}
