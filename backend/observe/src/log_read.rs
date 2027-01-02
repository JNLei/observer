//! Draft reads of log metadata, off by default: a bounded query, and a fetch by an opaque
//! reference it returned. For the synthetic proof approved in
//! <https://github.com/JNLei/observer/issues/86>, ahead of gate G2.
//!
//! Only a credential from [`Authority::issue_log_reader`] reads, and only its tenant's
//! event times and severity numbers. The tenant comes from the authority, never from the
//! request. The logs come from a backend behind a Unix socket in a directory that only the
//! operator can enter. It has no authentication of its own, so nothing but this process
//! may reach it: no TCP port, no redirect, no proxy. Nor is anything sent to it unless the
//! socket and the process that listens there are the operator's too.
//!
//! A reply of the backend that breaks the contract anywhere is refused whole. That cannot
//! show that a store kept tenants apart, only that the backend says so for each row.

use crate::{
    admission::Lane,
    authority::{check_private, public_id_ok, random_hex, Authority, Key, LogMetadataAccess},
    clock,
    ingest::{self, json_reply, App, JSON},
    Error, Result,
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, client::conn::http1, header, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    io::ErrorKind,
    ops::Range,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::UnixStream, sync::oneshot, task::JoinSet, time::timeout};

/// Longest window of one query: an hour.
const WINDOW_NS: u64 = 3_600 * 1_000_000_000;
/// Most logs in one reply.
const LOGS: usize = 100;
/// Reads at one time, in all and for one tenant, so that none can take all of them.
const READS: usize = 4;
const TENANT_READS: usize = 2;
/// For one exchange with the backend, from connecting to the end of its reply.
const BACKEND_TIME: Duration = Duration::from_secs(2);
const BACKEND_BYTES: usize = 64 * 1024;
/// Most references one reader holds. Its oldest give way, never those of another.
const REFERENCES: usize = 1000;
/// Most readers that hold references. Another one is refused until some have expired.
const READERS: usize = 64;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Query {
    start_ns: u64,
    end_ns: u64,
    limit: usize,
}

impl Query {
    fn well_formed(&self) -> bool {
        let length = self.end_ns.checked_sub(self.start_ns);
        length.is_some_and(|n| (1..=WINDOW_NS).contains(&n)) && (1..=LOGS).contains(&self.limit)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fetch {
    reference: String,
}

enum Asked {
    Query(Query),
    Fetch(Fetch),
}

/// One log as the backend describes it. Its id, version and tenant stay in this process.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
    /// The tenant stored with the log, not the one that was asked for.
    tenant: String,
    id: String,
    time_ns: u64,
    /// 0 if the log has none.
    severity: u8,
    /// A digest of everything stored about the log.
    version: String,
}

impl Row {
    fn public(&self, reference: &str) -> Value {
        json!({"reference": reference, "time_ns": self.time_ns, "severity": self.severity})
    }
}

/// A reply of the backend.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Page {
    /// The tenant it was asked for, also when there are no rows.
    tenant: String,
    rows: Vec<Row>,
    /// More logs matched than were returned.
    truncated: bool,
    /// Logs were left out because what is stored for them is ambiguous.
    withheld: bool,
}

impl Page {
    /// Whether this can be an answer about `tenant`, `window` and `limit`: rows by time,
    /// then id in byte order, and no id twice.
    fn keeps_contract(&self, tenant: &str, window: &Range<u64>, limit: usize) -> bool {
        let mut ids = HashSet::new();
        self.tenant == tenant
            && self.rows.len() <= limit
            && self.rows.iter().all(|row| {
                row.tenant == tenant
                    && window.contains(&row.time_ns)
                    && row.severity <= 24
                    && id_ok(&row.id)
                    && version_ok(&row.version)
                    && ids.insert(&row.id)
            })
            && self
                .rows
                .windows(2)
                .all(|pair| (pair[0].time_ns, &pair[0].id) < (pair[1].time_ns, &pair[1].id))
    }
}

/// Whether `id` has the form of [`crate::stored::record_id`].
fn id_ok(id: &str) -> bool {
    id.split_once('-').is_some_and(|(batch, ordinal)| {
        public_id_ok(batch)
            && ordinal
                .parse::<u64>()
                .is_ok_and(|n| n.to_string() == ordinal)
    })
}

/// A SHA-256 digest in lowercase hex.
fn version_ok(version: &str) -> bool {
    version.len() == 64
        && version
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Who holds a reference: tenant and service account, so that rotating the credential
/// keeps it.
type Reader = (u64, String);

struct Issued {
    reference: String,
    row: Row,
    /// By [`clock::elapsed`].
    ends: Duration,
}

/// What the references stand for, in this process only.
#[derive(Default)]
struct References(HashMap<Reader, VecDeque<Issued>>);

impl References {
    fn add(
        &mut self,
        reader: Reader,
        new: Vec<(String, Row)>,
        now: Duration,
        ttl: Duration,
    ) -> Result<()> {
        // All live equally long, so each reader's oldest end first.
        self.0.retain(|_, held| {
            while held.front().is_some_and(|i| i.ends <= now) {
                held.pop_front();
            }
            !held.is_empty()
        });
        if new.is_empty() {
            return Ok(());
        }
        if self.0.len() >= READERS && !self.0.contains_key(&reader) {
            return Err(Error::Unavailable);
        }
        let held = self.0.entry(reader).or_default();
        held.extend(new.into_iter().map(|(reference, row)| Issued {
            reference,
            row,
            ends: now + ttl,
        }));
        held.drain(..held.len().saturating_sub(REFERENCES));
        Ok(())
    }

    /// What `reference` stands for. Another reader's is as unknown as one that was made up
    /// or has expired.
    fn find(&self, reader: &Reader, reference: &str, now: Duration) -> Option<&Row> {
        let held = self.0.get(reader)?;
        let found = held.iter().find(|i| i.reference == reference)?;
        (now < found.ends).then_some(&found.row)
    }
}

/// The draft reads, if they are switched on.
pub(crate) struct LogReads {
    socket: PathBuf,
    /// Who must own the socket and listen there: the user of this process.
    owner: u32,
    ttl: Duration,
    lane: Arc<Lane>,
    references: Mutex<References>,
}

/// Whether only the operator can reach `socket`, and whether what is there is a socket of
/// `owner`: no link, which could lead out of the directory, and no second name for one.
/// Its own mode does not matter in such a directory. `false` if nothing is there.
fn private_socket(socket: &Path, owner: u32) -> Result<bool> {
    check_private(socket.parent().ok_or(Error::Invalid)?, true)?;
    match fs::symlink_metadata(socket) {
        Ok(m) if m.file_type().is_socket() && m.uid() == owner && m.nlink() == 1 => Ok(true),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        _ => Err(Error::Internal),
    }
}

/// Run `f` off the async workers, because it waits for the authority.
async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|_| Error::Internal)?
}

impl LogReads {
    /// Refuses a path that is no socket address, whose directory others can enter, or where
    /// there is anything but a socket of this user. It need not exist yet.
    pub(crate) fn new(socket: &Path, ttl: Duration) -> Result<Self> {
        if !socket.is_absolute() || std::os::unix::net::SocketAddr::from_pathname(socket).is_err() {
            return Err(Error::Invalid);
        }
        // SAFETY: geteuid takes no arguments and has no failure mode.
        let owner = unsafe { libc::geteuid() };
        private_socket(socket, owner)?;
        Ok(Self {
            socket: socket.to_owned(),
            owner,
            ttl,
            lane: Lane::new(READS, 0, TENANT_READS, 0),
            references: Mutex::default(),
        })
    }

    /// How many references are held, expired ones included.
    pub(crate) fn held(&self) -> usize {
        let references = self.references.lock().unwrap();
        references.0.values().map(VecDeque::len).sum()
    }

    fn find(&self, reader: &Reader, reference: &str) -> Result<Option<Row>> {
        let now = clock::elapsed()?;
        let references = self.references.lock().map_err(|_| Error::Internal)?;
        Ok(references.find(reader, reference, now).cloned())
    }

    fn register(&self, reader: Reader, new: Vec<(String, Row)>) -> Result<()> {
        let mut references = self.references.lock().map_err(|_| Error::Internal)?;
        references.add(reader, new, clock::elapsed()?, self.ttl)
    }

    /// Ask the backend for `access`'s tenant, after deciding again that it may be read.
    /// Whatever goes wrong there is one refusal, never an empty answer.
    async fn ask(
        &self,
        authority: &Arc<Authority>,
        access: &Arc<LogMetadataAccess>,
        path: &str,
        mut request: Value,
        window: Range<u64>,
        limit: usize,
    ) -> Result<Page> {
        let (authority, access) = (authority.clone(), access.clone());
        let (socket, owner) = (self.socket.clone(), self.owner);
        let tenant = blocking(move || {
            if private_socket(&socket, owner) != Ok(true) {
                eprintln!("observe log read: the backend's socket is missing or not private");
                return Err(Error::Unavailable);
            }
            // The name is what the consumer stamps on each log. It is unique, and nothing
            // renames a tenant.
            let tenant = authority
                .tenant_name(access.tenant_id())
                .map_err(|_| Error::Unavailable)?;
            authority.recheck_log_metadata(&access)?;
            Ok(tenant)
        })
        .await?;
        request["tenant"] = json!(tenant);
        let answer = timeout(BACKEND_TIME, self.exchange(path, request.to_string())).await;
        let fault = match answer {
            Ok(Ok(page)) if page.keeps_contract(&tenant, &window, limit) => return Ok(page),
            Ok(Ok(_)) => "broke the contract",
            Ok(Err(fault)) => fault,
            Err(_) => "took too long",
        };
        eprintln!("observe log read: the backend {fault}");
        Err(Error::Unavailable)
    }

    async fn exchange(&self, path: &str, request: String) -> Result<Page, &'static str> {
        let stream = UnixStream::connect(&self.socket)
            .await
            .map_err(|_| "cannot be reached")?;
        // What is connected to, also if the socket was replaced since it was looked at.
        if !stream.peer_cred().is_ok_and(|p| p.uid() == self.owner) {
            return Err("belongs to another user");
        }
        let (mut sender, connection) = http1::Builder::new()
            .max_buf_size(8192)
            .max_headers(32)
            .handshake(TokioIo::new(stream))
            .await
            .map_err(|_| "cannot be reached")?;
        // Dropping the set ends the connection, also when this is cancelled.
        let mut transport = JoinSet::new();
        transport.spawn(async move {
            let _ = connection.await;
        });
        let request = Request::post(path)
            .header(header::HOST, "localhost")
            .header(header::CONTENT_TYPE, JSON)
            .body(Full::new(Bytes::from(request)))
            .map_err(|_| "cannot be asked")?;
        let reply = sender
            .send_request(request)
            .await
            .map_err(|_| "did not answer")?;
        let media = ingest::single(reply.headers(), "content-type");
        if reply.status() != StatusCode::OK
            || media != Ok(Some(JSON))
            || reply.headers().contains_key(header::CONTENT_ENCODING)
        {
            return Err("refused");
        }
        let body = Limited::new(reply.into_body(), BACKEND_BYTES)
            .collect()
            .await
            .map_err(|_| "sent too much or broke off")?;
        serde_json::from_slice(&body.to_bytes()).map_err(|_| "broke the contract")
    }
}

/// `POST /api/v1/draft/log-metadata/fetch` if `fetch`, otherwise `…/query`.
pub(crate) async fn read(
    app: &App,
    reads: &LogReads,
    key: Key,
    req: Request<Incoming>,
    fetch: bool,
) -> Result<Response<Full<Bytes>>> {
    let authority = app.authority().clone();
    let access = {
        let authority = authority.clone();
        Arc::new(blocking(move || authority.log_metadata_access(&key)).await?)
    };
    let asked = if fetch {
        Asked::Fetch(ingest::json_body(req).await?)
    } else {
        let query: Query = ingest::json_body(req).await?;
        if !query.well_formed() {
            return Err(Error::Invalid);
        }
        Asked::Query(query)
    };
    let reader = (access.tenant_id(), access.principal().to_owned());
    let _permit = reads
        .lane
        .enter(reader.0, 0)
        .map_err(|_| Error::Unavailable)?;

    let mut new = Vec::new();
    let answer = match asked {
        Asked::Query(query) => {
            let window = query.start_ns..query.end_ns;
            let request = json!({"start_ns": window.start, "end_ns": window.end,
                "limit": query.limit});
            let path = "/draft/v1/logs/range";
            let page = reads
                .ask(&authority, &access, path, request, window, query.limit)
                .await?;
            let mut logs = Vec::new();
            for row in page.rows {
                let reference = random_hex::<16>()?;
                logs.push(row.public(&reference));
                new.push((reference, row));
            }
            Ok(json_reply(
                200,
                json!({"logs": logs, "truncated": page.truncated, "withheld": page.withheld}),
            ))
        }
        Asked::Fetch(Fetch { reference }) => match reads.find(&reader, &reference)? {
            None => Err(Error::Missing),
            Some(row) => {
                let window = row.time_ns..row.time_ns.saturating_add(1);
                let request = json!({"id": row.id, "time_ns": row.time_ns});
                let path = "/draft/v1/logs/record";
                let page = reads
                    .ask(&authority, &access, path, request, window, 1)
                    .await?;
                let found = page.rows.first();
                if page.truncated
                    || (page.withheld && found.is_some())
                    || found.is_some_and(|found| found.id != row.id)
                {
                    return Err(Error::Unavailable);
                }
                // Gone, changed, ambiguous, or the reference expired meanwhile.
                if found == Some(&row) && reads.find(&reader, &reference)?.is_some() {
                    Ok(json_reply(200, json!({"log": row.public(&reference)})))
                } else {
                    Err(Error::Missing)
                }
            }
        },
    };

    // That there is nothing is also something only a reader may learn.
    let (to, released) = oneshot::channel();
    blocking(move || authority.release_log_metadata(&access, (answer, new), to)).await?;
    let (answer, new) = released.await.map_err(|_| Error::Internal)?;
    reads.register(reader, new)?;
    answer
}

#[cfg(test)]
mod tests {
    use super::*;

    const TTL: Duration = Duration::from_secs(300);

    fn row(n: u64) -> Row {
        Row {
            tenant: "alpha".into(),
            id: format!("{}-{n}", "a".repeat(32)),
            time_ns: n,
            severity: 9,
            version: "0".repeat(64),
        }
    }

    fn reader(n: usize) -> Reader {
        (1, format!("{n}"))
    }

    fn some(range: Range<u64>) -> Vec<(String, Row)> {
        range.map(|n| (format!("r{n}"), row(n))).collect()
    }

    #[test]
    fn a_reader_only_displaces_its_own_references() {
        let now = Duration::from_secs(1);
        let most = REFERENCES as u64;
        let mut held = References::default();
        held.add(reader(0), some(0..1), now, TTL).unwrap();
        held.add(reader(1), some(0..most), now, TTL).unwrap();
        held.add(reader(1), some(most..most + 1), now, TTL).unwrap();
        assert_eq!(held.0[&reader(1)].len(), REFERENCES);
        assert_eq!(held.find(&reader(1), "r0", now), None);
        assert_eq!(held.find(&reader(1), "r1", now), Some(&row(1)));
        assert_eq!(held.find(&reader(0), "r0", now), Some(&row(0)));
        assert_eq!(held.find(&(2, "0".into()), "r0", now), None, "tenant");

        for n in 2..READERS {
            held.add(reader(n), some(0..1), now, TTL).unwrap();
        }
        let another = held.add(reader(READERS), some(0..1), now, TTL);
        assert_eq!(another, Err(Error::Unavailable));
        assert_eq!(held.add(reader(READERS), vec![], now, TTL), Ok(()));
        assert_eq!(held.add(reader(0), some(1..2), now, TTL), Ok(()));
        assert_eq!(held.find(&reader(0), "r0", now), Some(&row(0)));
    }

    #[test]
    fn references_end_and_make_room() {
        let now = Duration::from_secs(1);
        let mut held = References::default();
        for n in 0..READERS {
            held.add(reader(n), some(0..1), now, TTL).unwrap();
        }
        let last = now + TTL - Duration::from_nanos(1);
        assert!(held.find(&reader(0), "r0", last).is_some());
        assert_eq!(held.find(&reader(0), "r0", now + TTL), None);
        held.add(reader(READERS), some(0..1), now + TTL, TTL)
            .unwrap();
        assert_eq!(held.0.len(), 1);
    }

    /// The owner decides, of the socket's node and of whoever listens. Changing a real owner
    /// takes root, so the same socket is held against another user.
    #[test]
    fn a_socket_of_another_user_gets_nothing() {
        use std::{io::Read, os::unix::net::UnixListener};
        let name = format!("obs-lr-{}", random_hex::<4>().unwrap());
        let dir = std::env::temp_dir().join(name);
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700)).unwrap();
        let socket = dir.join("b.sock");
        let mut reads = LogReads::new(&socket, TTL).unwrap();
        let me = reads.owner;
        assert_eq!(private_socket(&socket, me), Ok(false));
        let listener = UnixListener::bind(&socket).unwrap();
        assert_eq!(private_socket(&socket, me), Ok(true));
        assert_eq!(private_socket(&socket, me + 1), Err(Error::Internal));

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // What arrives if the backend hangs up after the first bytes, or at the end.
        let mut ask = |owner| {
            reads.owner = owner;
            let listener = listener.try_clone().unwrap();
            let heard = std::thread::spawn(move || {
                let mut bytes = [0; 64];
                let n = listener.accept().unwrap().0.read(&mut bytes).unwrap();
                bytes[..n].to_vec()
            });
            let fault = runtime
                .block_on(reads.exchange("/x", "{}".into()))
                .unwrap_err();
            (fault, heard.join().unwrap())
        };
        assert_eq!(ask(me + 1), ("belongs to another user", vec![]));
        let (fault, heard) = ask(me);
        assert_eq!(fault, "did not answer");
        assert!(heard.starts_with(b"POST /x"), "control");
        fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn only_ids_and_versions_of_the_known_form() {
        let batch = "0123456789abcdef".repeat(2);
        for good in ["0", "7", "18446744073709551615"] {
            assert!(id_ok(&format!("{batch}-{good}")), "{good}");
        }
        for bad in ["", "-1", "+1", "01", "x", "1-1", "18446744073709551616"] {
            assert!(!id_ok(&format!("{batch}-{bad}")), "{bad}");
        }
        assert!(!id_ok(&batch));
        assert!(!id_ok(&format!("{}-0", batch.to_uppercase())));
        assert!(version_ok(&batch.repeat(2)));
        assert!(!version_ok(&batch));
        assert!(!version_ok(&batch.to_uppercase().repeat(2)));
    }
}
