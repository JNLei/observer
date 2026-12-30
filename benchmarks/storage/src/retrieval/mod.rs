//! A private fixture for the first slice of TEST-006 (issue #71): log metadata
//! queries and reference fetches over an adapter, for synthetic service accounts
//! with an explicit grant. Compiled for tests only. It is no API, schema or
//! permission of the product, and its [`Authority`] is not the product's.
//!
//! The tenant and subject come from the credential alone. The grant, the
//! credential and its scope are read again before every store read and before
//! anything is released. See `docs/implementation/test-006-retrieval-fixture.md`.

mod authority;
#[cfg(test)]
mod tests;

use crate::clickhouse::encode_data;
use crate::contract::{Adapter, Call, RecordId, Signal, StoredRow, Window};
use crate::promote::{Field, Value};
use authority::{Authority, Caller, Right};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::sync::Mutex;
use std::time::Duration;

const MAX_WINDOW_NS: u64 = 3_600_000_000_000;
const MAX_PAGE: usize = 5;
/// Most rows one page may read from the store to find its records.
const SCAN: usize = 16;
const TIME_LIMIT: Duration = Duration::from_secs(1);

/// A record's versions can be at any time, and one that is overlooked makes an
/// ambiguous record look sound. A window leaves out its end, so a version at
/// `u64::MAX` itself is overlooked.
const EVER: Window = Window {
    start_ns: 0,
    end_ns: u64::MAX,
};

/// Fixed so that runs repeat. A real one must be secret and random.
const SECRET: &[u8] = b"synthetic fixture secret";

/// All a caller learns when it gets no answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
enum Refusal {
    /// Whatever is wrong with the credential or its rights.
    Denied,
    /// The request is malformed, or names something it may not choose.
    Invalid,
    /// The reference or cursor does not lead to a record for this caller.
    NotFound,
    /// The page would take more than [`SCAN`] rows.
    TooBroad,
    /// The authority or the store cannot answer.
    Unavailable,
}

/// All a caller learns about a log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct Metadata {
    reference: String,
    time_ns: u64,
    severity: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
struct LogPage {
    logs: Vec<Metadata>,
    /// How many pairs of time and record ID were left out here, all the caller's
    /// own, because the record has several versions or changed during the query.
    /// Versions at one time count once, and at two times twice.
    withheld: usize,
    next: Option<String>,
}

/// What an opaque handle stands for.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Target {
    Record { id: RecordId, version: Vec<u8> },
    Cursor { window: Window, after: Position },
}

/// Where a row stands in a page: event time, then record ID.
type Position = (u64, RecordId);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Issued {
    caller: Caller,
    signal: Signal,
    handle: String,
    target: Target,
}

struct Retrieval<'a, A> {
    store: &'a A,
    authority: &'a Authority,
    issued: Mutex<Vec<Issued>>,
}

/// One request: who it was accepted as, and the token to ask about again.
struct Session<'a> {
    token: &'a str,
    caller: Caller,
}

/// A digest of everything stored about the row.
fn version(row: &StoredRow) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(row.time_ns.to_be_bytes());
    hash.update(encode_data(&row.data));
    hash.finalize().to_vec()
}

/// The values of the `known` names. Any other name is refused, so there is no
/// way to ask for a tenant, subject or right, and so is a repeated one.
fn fields<'p, const N: usize>(
    params: &[(&str, &'p str)],
    known: [&str; N],
) -> Result<[Option<&'p str>; N], Refusal> {
    let mut values = [None; N];
    for (name, value) in params {
        let at = known.iter().position(|k| k == name);
        let slot = &mut values[at.ok_or(Refusal::Invalid)?];
        if slot.replace(*value).is_some() {
            return Err(Refusal::Invalid);
        }
    }
    Ok(values)
}

fn number(value: Option<&str>) -> Result<u64, Refusal> {
    let value = value.ok_or(Refusal::Invalid)?;
    value.parse().map_err(|_| Refusal::Invalid)
}

impl<'a, A: Adapter> Retrieval<'a, A> {
    fn new(store: &'a A, authority: &'a Authority) -> Self {
        Retrieval {
            store,
            authority,
            issued: Mutex::default(),
        }
    }

    fn open<'t>(&self, token: &'t str) -> Result<Session<'t>, Refusal> {
        let caller = self.authority.check(token, Right::ReadLogMetadata)?;
        Ok(Session { token, caller })
    }

    /// Ask the authority again, and let nothing continue as someone else.
    fn recheck(&self, session: &Session<'_>) -> Result<(), Refusal> {
        let now = self.open(session.token)?;
        if now.caller == session.caller {
            Ok(())
        } else {
            Err(Refusal::Denied)
        }
    }

    /// A handle to `target` for this caller. It says nothing, and the same
    /// target always gets the same one, whatever else is stored or issued.
    fn issue(&self, caller: &Caller, signal: Signal, target: Target) -> Issued {
        let signal_name = format!("{signal:?}");
        let mut parts = vec![
            SECRET.to_vec(),
            caller.tenant().as_str().into(),
            caller.subject().into(),
            signal_name.into(),
        ];
        match &target {
            Target::Record { id, version } => {
                parts.extend([b"record".to_vec(), id.as_str().into(), version.clone()]);
            }
            Target::Cursor { window, after } => {
                parts.extend([b"cursor".to_vec(), after.1.as_str().into()]);
                let times = [window.start_ns, window.end_ns, after.0];
                parts.extend(times.map(|t| t.to_be_bytes().to_vec()));
            }
        }
        let mut hash = Sha256::new();
        for part in parts {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        let handle = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        Issued {
            caller: caller.clone(),
            signal,
            handle,
            target,
        }
    }

    /// What `handle` stands for, if it was issued to this very caller for this
    /// signal. Anyone else's is as unknown as one that was made up.
    fn target(&self, caller: &Caller, signal: Signal, handle: &str) -> Result<Target, Refusal> {
        let issued = self.issued.lock().map_err(|_| Refusal::Unavailable)?;
        issued
            .iter()
            .find(|i| i.caller == *caller && i.signal == signal && i.handle == handle)
            .map(|i| i.target.clone())
            .ok_or(Refusal::NotFound)
    }

    /// The last check, then the handles become usable.
    fn release(&self, session: &Session<'_>, new: Vec<Issued>) -> Result<(), Refusal> {
        self.recheck(session)?;
        let mut issued = self.issued.lock().map_err(|_| Refusal::Unavailable)?;
        for one in new {
            if !issued.contains(&one) {
                issued.push(one);
            }
        }
        Ok(())
    }

    /// The record's row, if it has exactly one version now.
    async fn only_version(
        &self,
        session: &Session<'_>,
        id: &RecordId,
    ) -> Result<Option<StoredRow>, Refusal> {
        self.recheck(session)?;
        let call = Call::within(session.caller.tenant(), TIME_LIMIT);
        let page = self.store.record(call, Signal::Logs, id, EVER, 2).await;
        let page = page.map_err(|_| Refusal::Unavailable)?;
        let sound = !page.truncated && page.rows.iter().all(|row| *row == page.rows[0]);
        Ok(page.rows.into_iter().next().filter(|_| sound))
    }

    fn describe(&self, caller: &Caller, row: &StoredRow) -> (Metadata, Issued) {
        let target = Target::Record {
            id: row.id.clone(),
            version: version(row),
        };
        let issued = self.issue(caller, Signal::Logs, target);
        let severity = match row.promoted.values.get(&Field::Severity) {
            Some(Value::Int(n)) => Some(*n),
            _ => None,
        };
        let metadata = Metadata {
            reference: issued.handle.clone(),
            time_ns: row.time_ns,
            severity,
        };
        (metadata, issued)
    }

    /// Takes `start_ns`, `end_ns` and `limit`, or `cursor` and `limit`: a cursor
    /// keeps its window.
    async fn query(&self, token: &str, params: &[(&str, &str)]) -> Result<LogPage, Refusal> {
        let session = self.open(token)?;
        let caller = &session.caller;
        let [start, end, limit, cursor] =
            fields(params, ["start_ns", "end_ns", "limit", "cursor"])?;
        let limit = usize::try_from(number(limit)?).map_err(|_| Refusal::Invalid)?;
        if !(1..=MAX_PAGE).contains(&limit) {
            return Err(Refusal::Invalid);
        }
        let (window, after) = match cursor {
            Some(_) if start.is_some() || end.is_some() => return Err(Refusal::Invalid),
            Some(cursor) => match self.target(caller, Signal::Logs, cursor)? {
                Target::Cursor { window, after } => (window, Some(after)),
                Target::Record { .. } => return Err(Refusal::NotFound),
            },
            None => {
                let (start_ns, end_ns) = (number(start)?, number(end)?);
                (Window { start_ns, end_ns }, None)
            }
        };
        let length = window.end_ns.checked_sub(window.start_ns);
        if !length.is_some_and(|n| (1..=MAX_WINDOW_NS).contains(&n)) {
            return Err(Refusal::Invalid);
        }

        // Nothing has been awaited since `open` checked.
        let rest = Window {
            start_ns: after.as_ref().map_or(window.start_ns, |a| a.0),
            ..window
        };
        let call = Call::within(caller.tenant(), TIME_LIMIT);
        let page = self.store.time_range(call, Signal::Logs, rest, SCAN).await;
        let page = page.map_err(|_| Refusal::Unavailable)?;
        let mut rows = page.rows;
        let position = |row: &StoredRow| (row.time_ns, row.id.clone());
        rows.retain(|row| after.as_ref().is_none_or(|after| position(row) > *after));
        rows.dedup_by_key(|row| position(row));
        if rows.is_empty() && page.truncated {
            // More rows at one time than a page may read: no way to go on.
            // That says something about the rows, so it too needs a live right.
            self.recheck(&session)?;
            return Err(Refusal::TooBroad);
        }
        let more = page.truncated || rows.len() > limit;
        rows.truncate(limit);

        let (mut logs, mut new, mut withheld) = (Vec::new(), Vec::new(), 0);
        for row in &rows {
            if self.only_version(&session, &row.id).await?.as_ref() == Some(row) {
                let (metadata, issued) = self.describe(caller, row);
                logs.push(metadata);
                new.push(issued);
            } else {
                withheld += 1;
            }
        }
        let last = rows.last().filter(|_| more).map(position);
        let next = last.map(|after| {
            let cursor = self.issue(caller, Signal::Logs, Target::Cursor { window, after });
            new.push(cursor.clone());
            cursor.handle
        });
        self.release(&session, new)?;
        Ok(LogPage {
            logs,
            withheld,
            next,
        })
    }

    /// Takes `reference`. It finds the record; only the live grant opens it.
    async fn fetch(&self, token: &str, params: &[(&str, &str)]) -> Result<Metadata, Refusal> {
        let session = self.open(token)?;
        let [reference] = fields(params, ["reference"])?;
        let reference = reference.ok_or(Refusal::Invalid)?;
        let target = self.target(&session.caller, Signal::Logs, reference)?;
        let Target::Record { id, version: bound } = target else {
            return Err(Refusal::NotFound);
        };
        let row = self.only_version(&session, &id).await?;
        self.release(&session, Vec::new())?;
        let row = row.filter(|row| version(row) == bound);
        let (metadata, _) = self.describe(&session.caller, &row.ok_or(Refusal::NotFound)?);
        Ok(metadata)
    }
}
