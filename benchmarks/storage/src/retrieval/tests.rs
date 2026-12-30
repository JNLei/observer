use super::authority::{Credential, Kind};
use super::*;
use crate::contract::{
    AggregateQuery, AggregateResult, BatchId, Data, Declarations, LogData, Page, Row, SpanData,
    StoreError, TenantId, TraceId,
};
use crate::controls::{Broken, Fault};
use crate::memory::Memory;
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as Any, AnyValue, InstrumentationScope, KeyValue,
};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::Span;
use std::sync::atomic::{AtomicU64, Ordering};

const T: u64 = 1_700_000_000_000_000_000;
const LATER: u64 = 1_000;

// Tokens. Both tenants have a subject called `reader`.
const ALPHA: &str = "alpha-reader";
const ALPHA_STATUS: &str = "alpha-reader-status-only";
const ALPHA_SECOND: &str = "alpha-reader-second-credential";
const ALPHA_OTHER: &str = "alpha-other-reader";
const BRAVO: &str = "bravo-reader";

const ALPHA_SEVERITY: i32 = 9;
const BRAVO_SEVERITY: i32 = 17;

type Change = fn(&Authority);

fn tenant(name: &str) -> TenantId {
    TenantId::new(name).unwrap()
}

/// One read the store answered: what was asked, in which tenant, and how many
/// rows it cost.
#[derive(Clone, Debug, PartialEq)]
struct Read {
    tenant: TenantId,
    asked: String,
    rows: usize,
    truncated: bool,
}

/// An adapter whose reads are noted, and during one of which the authority can
/// change: after the store has its answer, before the caller gets it.
struct Watched<'a, A> {
    inner: &'a A,
    authority: &'a Authority,
    reads: Mutex<Vec<Read>>,
    during: Mutex<Option<(usize, Change)>>,
}

impl<'a, A> Watched<'a, A> {
    fn new(inner: &'a A, authority: &'a Authority) -> Self {
        Watched {
            inner,
            authority,
            reads: Mutex::default(),
            during: Mutex::default(),
        }
    }

    fn take(&self) -> Vec<Read> {
        std::mem::take(&mut self.reads.lock().unwrap())
    }

    fn note(&self, call: Call<'_>, asked: String, page: &Page) {
        let mut reads = self.reads.lock().unwrap();
        reads.push(Read {
            tenant: call.tenant.clone(),
            asked,
            rows: page.rows.len(),
            truncated: page.truncated,
        });
        if let Some((nth, change)) = *self.during.lock().unwrap() {
            if nth == reads.len() {
                change(self.authority);
            }
        }
    }
}

impl<A: Adapter> Adapter for Watched<'_, A> {
    fn declarations(&self) -> Declarations {
        self.inner.declarations()
    }

    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError> {
        self.inner.write(call, batch, rows).await
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let page = self.inner.time_range(call, signal, window, limit).await?;
        self.note(call, format!("{signal:?} {window:?} {limit}"), &page);
        Ok(page)
    }

    async fn trace(
        &self,
        _: Call<'_>,
        _: Signal,
        _: TraceId,
        _: Window,
        _: usize,
    ) -> Result<Page, StoreError> {
        Err(StoreError::Invalid("the fixture looks up no trace"))
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let page = self.inner.record(call, signal, id, window, limit).await?;
        self.note(call, format!("{signal:?} {id:?} {window:?} {limit}"), &page);
        Ok(page)
    }
}

fn text(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(Any::StringValue(value.into())),
        }),
        key_strindex: 0,
    }
}

/// A log at `T + at`. Everything a reply must leave out says `canary`, and the
/// telemetry names a tenant, which must count for nothing.
fn log(id: &str, at: u64, severity: i32) -> Row {
    let attributes = || vec![text("canary.key", "canary"), text("tenant.id", "alpha")];
    Row {
        id: RecordId::new(id).unwrap(),
        data: Data::Log(Box::new(LogData {
            resource: Some(Resource {
                attributes: [attributes(), vec![text("service.name", "canary")]].concat(),
                ..Resource::default()
            }),
            scope: Some(InstrumentationScope {
                name: "canary".into(),
                attributes: attributes(),
                ..InstrumentationScope::default()
            }),
            resource_schema_url: "canary".into(),
            scope_schema_url: "canary".into(),
            record: LogRecord {
                time_unix_nano: T + at,
                severity_number: severity,
                severity_text: "canary".into(),
                body: text("", "canary").value,
                attributes: attributes(),
                trace_id: vec![7; 16],
                span_id: vec![7; 8],
                ..LogRecord::default()
            },
        })),
    }
}

async fn write<A: Adapter>(store: &A, to: &str, rows: &[Row]) {
    static BATCH: AtomicU64 = AtomicU64::new(0);
    let batch = BatchId::new(format!("batch-{}", BATCH.fetch_add(1, Ordering::Relaxed))).unwrap();
    let to = tenant(to);
    store.write(Call::new(&to), &batch, rows).await.unwrap();
}

async fn delete(store: &Memory, from: &str, ids: &[&str]) {
    let ids: Vec<_> = ids.iter().map(|id| RecordId::new(*id).unwrap()).collect();
    let from = tenant(from);
    let done = store.delete(Call::new(&from), Signal::Logs, &ids).await;
    done.unwrap();
}

const IDS: [&str; 5] = ["log-1", "log-2", "log-3", "log-4", "log-5"];

/// The same IDs at the same times in both tenants. `log-1` is the same record in
/// both to the last byte; the others differ in severity.
async fn fill<A: Adapter>(store: &A) {
    for (name, severity) in [("alpha", ALPHA_SEVERITY), ("bravo", BRAVO_SEVERITY)] {
        let row = |(id, at)| log(id, at, if at == 0 { 1 } else { severity });
        let rows: Vec<_> = IDS.into_iter().zip(0..).map(row).collect();
        write(store, name, &rows).await;
    }
}

fn authority() -> Authority {
    let authority = Authority::default();
    let both = [Right::ReadStatus, Right::ReadLogMetadata];
    for (token, name, subject, scope) in [
        (ALPHA, "alpha", "reader", &both[..]),
        (ALPHA_SECOND, "alpha", "reader", &both[..]),
        (ALPHA_STATUS, "alpha", "reader", &both[..1]),
        (ALPHA_OTHER, "alpha", "other", &both[..]),
        (BRAVO, "bravo", "reader", &both[..]),
    ] {
        let credential = Credential {
            kind: Kind::ServiceAccount,
            tenant: tenant(name),
            subject,
            scope: scope.to_vec(),
            expires: LATER,
        };
        authority.add(token, credential);
    }
    for (name, subject) in [("alpha", "reader"), ("alpha", "other"), ("bravo", "reader")] {
        for right in both {
            authority.grant(&tenant(name), subject, right);
        }
    }
    authority
}

async fn world() -> (Memory, Authority) {
    let memory = Memory::default();
    fill(&memory).await;
    (memory, authority())
}

/// The hour that holds every record, as a caller asks for it.
fn hour() -> [(&'static str, String); 2] {
    [
        ("start_ns", T.to_string()),
        ("end_ns", (T + MAX_WINDOW_NS).to_string()),
    ]
}

async fn first<A: Adapter>(
    logs: &Retrieval<'_, A>,
    token: &str,
    limit: &str,
) -> Result<LogPage, Refusal> {
    let [start, end] = hour();
    let params = [(start.0, &*start.1), (end.0, &*end.1), ("limit", limit)];
    logs.query(token, &params).await
}

async fn next<A: Adapter>(
    logs: &Retrieval<'_, A>,
    token: &str,
    cursor: &str,
) -> Result<LogPage, Refusal> {
    let params = [("cursor", cursor), ("limit", "2")];
    logs.query(token, &params).await
}

async fn fetch<A: Adapter>(
    logs: &Retrieval<'_, A>,
    token: &str,
    reference: &str,
) -> Result<Metadata, Refusal> {
    logs.fetch(token, &[("reference", reference)]).await
}

/// Pages of two from `page` on.
async fn walk<A: Adapter>(logs: &Retrieval<'_, A>, token: &str, page: LogPage) -> Vec<LogPage> {
    let mut pages = vec![page];
    while let Some(cursor) = &pages[pages.len() - 1].next {
        let page = next(logs, token, cursor).await.unwrap();
        pages.push(page);
    }
    pages
}

/// A whole reply as bytes, so that content and length are compared.
fn bytes<T: Serialize>(reply: &Result<T, Refusal>) -> Vec<u8> {
    serde_json::to_vec(reply).unwrap()
}

fn seen(page: &LogPage) -> Vec<(u64, Option<u64>)> {
    page.logs
        .iter()
        .map(|m| (m.time_ns - T, m.severity))
        .collect()
}

#[tokio::test]
async fn each_subject_reads_and_resolves_only_its_own_colliding_records() {
    let (memory, authority) = world().await;
    let logs = Retrieval::new(&memory, &authority);
    let mut references = Vec::new();
    for (token, severity) in [(ALPHA, 9), (BRAVO, 17)] {
        let page = first(&logs, token, "5").await.unwrap();
        let own = |at| (at, Some(if at == 0 { 1 } else { severity }));
        assert_eq!(seen(&page), (0..5).map(own).collect::<Vec<_>>());
        assert_eq!((page.withheld, &page.next), (0, &None));
        for metadata in &page.logs {
            let fetched = fetch(&logs, token, &metadata.reference).await;
            assert_eq!(fetched.as_ref(), Ok(metadata));
            references.push(metadata.reference.clone());
        }
        // Two at a time gives the same records and references.
        let start = first(&logs, token, "2").await.unwrap();
        let pages = walk(&logs, token, start).await;
        assert_eq!(pages.len(), 3);
        let paged: Vec<_> = pages.into_iter().flat_map(|p| p.logs).collect();
        assert_eq!(paged, page.logs);
    }
    // The record that both tenants hold byte for byte has a reference in each.
    references.sort();
    references.dedup();
    assert_eq!(references.len(), 10);
}

/// Rights to status, a grant without scope, scope without a grant, a grant in the
/// other tenant, and other kinds of caller open nothing, with or without a
/// reference in hand.
#[tokio::test]
async fn only_a_scoped_service_account_with_the_grant_may_read() {
    let (memory, authority) = world().await;
    let (alpha, bravo) = (tenant("alpha"), tenant("bravo"));
    let metadata = Right::ReadLogMetadata;
    let both = vec![Right::ReadStatus, metadata];
    let add = |token, kind, subject, scope: &[Right]| {
        let credential = Credential {
            kind,
            tenant: alpha.clone(),
            subject,
            scope: scope.to_vec(),
            expires: LATER,
        };
        authority.add(token, credential);
        authority.grant(&alpha, subject, Right::ReadStatus);
    };
    add("ungranted", Kind::ServiceAccount, "new", &both);
    add("elsewhere", Kind::ServiceAccount, "elsewhere", &both);
    authority.grant(&bravo, "elsewhere", metadata);
    // These two hold everything a service account needs, and are still refused.
    for (token, kind) in [("task", Kind::Task), ("human", Kind::Human)] {
        add(token, kind, token, &both);
        authority.grant(&alpha, token, metadata);
    }

    let store = Watched::new(&memory, &authority);
    let logs = Retrieval::new(&store, &authority);
    let page = first(&logs, ALPHA, "2").await.unwrap();
    let (reference, cursor) = (&page.logs[0].reference, page.next.as_ref().unwrap());
    store.take();
    let refused = [ALPHA_STATUS, "ungranted", "elsewhere", "task", "human"];
    for token in refused {
        // A working credential, so it is refused for what it may not do.
        assert!(authority.check(token, Right::ReadStatus).is_ok(), "{token}");
    }
    for token in refused.into_iter().chain(["unknown", ""]) {
        assert_eq!(first(&logs, token, "2").await, Err(Refusal::Denied));
        assert_eq!(next(&logs, token, cursor).await, Err(Refusal::Denied));
        assert_eq!(fetch(&logs, token, reference).await, Err(Refusal::Denied));
        // Refused before the request is looked at.
        assert_eq!(logs.query(token, &[]).await, Err(Refusal::Denied));
        assert_eq!(fetch(&logs, token, "made up").await, Err(Refusal::Denied));
    }
    assert_eq!(store.take(), []);

    // The grant is all that was missing.
    authority.grant(&alpha, "new", metadata);
    assert!(first(&logs, "ungranted", "2").await.is_ok());
}

#[tokio::test]
async fn a_caller_cannot_choose_its_tenant_or_rights_or_an_unbounded_query() {
    let (memory, authority) = world().await;
    let store = Watched::new(&memory, &authority);
    let logs = Retrieval::new(&store, &authority);
    let page = first(&logs, ALPHA, "2").await.unwrap();
    let (reference, cursor) = (&*page.logs[0].reference, page.next.as_deref().unwrap());
    store.take();
    let [start, end] = hour();
    let (start, end) = ((start.0, &*start.1), (end.0, &*end.1));
    let plain = [start, end, ("limit", "2")];
    let with = |more: &[(&'static str, &'static str)]| [&plain[..], more].concat();

    for name in ["tenant", "tenant_id", "X-Scope-OrgID", "subject", "scope"] {
        // Naming what the credential already says is refused as well.
        for value in ["alpha", "bravo", "reader", "read_log_metadata", ""] {
            let more = (name, value);
            let query = logs.query(ALPHA, &with(&[more])).await;
            assert_eq!(query, Err(Refusal::Invalid), "{more:?}");
            let paged = [("cursor", cursor), ("limit", "2"), more];
            assert_eq!(logs.query(ALPHA, &paged).await, Err(Refusal::Invalid));
            let fetched = logs.fetch(ALPHA, &[("reference", reference), more]).await;
            assert_eq!(fetched, Err(Refusal::Invalid), "{more:?}");
        }
    }

    let late = (T + MAX_WINDOW_NS + 1).to_string();
    for params in [
        with(&[("limit", "2")]),
        vec![start, end],
        vec![start, end, ("limit", "0")],
        vec![start, end, ("limit", "6")],
        vec![start, end, ("limit", "-1")],
        vec![start, ("limit", "2")],
        vec![end, ("limit", "2")],
        vec![start, ("end_ns", start.1), ("limit", "2")],
        vec![("start_ns", end.1), ("end_ns", start.1), ("limit", "2")],
        vec![start, ("end_ns", &*late), ("limit", "2")],
        // A cursor keeps the window it was issued for.
        vec![("cursor", cursor), start, ("limit", "2")],
        vec![("cursor", cursor), end, ("limit", "2")],
    ] {
        let reply = logs.query(ALPHA, &params).await;
        assert_eq!(reply, Err(Refusal::Invalid), "{params:?}");
    }
    assert_eq!(logs.fetch(ALPHA, &[]).await, Err(Refusal::Invalid));
    assert_eq!(store.take(), []);
    assert_eq!(logs.query(ALPHA, &plain).await, Ok(page));
}

#[tokio::test]
async fn replies_hold_minimal_metadata_only() {
    let (memory, authority) = world().await;
    let logs = Retrieval::new(&memory, &authority);
    let page = first(&logs, ALPHA, "2").await;
    let reference = &page.as_ref().unwrap().logs[1].reference;
    let fetched = fetch(&logs, ALPHA, reference).await;
    for reply in [bytes(&page), bytes(&fetched)] {
        let reply = String::from_utf8(reply).unwrap();
        for hidden in ["canary", "alpha", "bravo", "reader", "log-", "tenant"] {
            assert!(!reply.contains(hidden), "{hidden} in {reply}");
        }
    }
    let one = serde_json::json!({
        "reference": reference, "time_ns": T + 1, "severity": ALPHA_SEVERITY,
    });
    assert_eq!(serde_json::to_value(fetched.unwrap()).unwrap(), one);
    let page = serde_json::to_value(page.unwrap()).unwrap();
    assert_eq!(page["logs"][1], one);
    let names: Vec<_> = page.as_object().unwrap().keys().collect();
    assert_eq!(names, ["logs", "next", "withheld"]);
}

/// The same reply for a reference of another tenant, of another subject of the
/// same tenant, made up, and to a record that is gone.
#[tokio::test]
async fn foreign_forged_and_missing_references_look_the_same() {
    let (memory, authority) = world().await;
    let store = Watched::new(&memory, &authority);
    let logs = Retrieval::new(&store, &authority);
    let mut pages = Vec::new();
    for token in [ALPHA, BRAVO, ALPHA_OTHER] {
        pages.push(first(&logs, token, "2").await.unwrap());
    }
    let [mine, foreign, colleague] = &pages[..] else {
        unreachable!()
    };
    let own = &mine.logs[0].reference;
    let missing = &mine.logs[1].reference;
    // Not shared by the two subjects of alpha, who read the same record.
    assert_eq!(seen(mine), seen(colleague));
    assert_ne!(own, &colleague.logs[0].reference);
    delete(&memory, "alpha", &["log-2"]).await;

    store.take();
    let not_found = bytes(&fetch(&logs, ALPHA, missing).await);
    assert_eq!(not_found, br#"{"Err":"NotFound"}"#);
    assert_eq!(store.take().len(), 1);

    let flipped = |at: usize| {
        let mut forged = own.clone().into_bytes();
        forged[at] = if forged[at] == b'0' { b'1' } else { b'0' };
        String::from_utf8(forged).unwrap()
    };
    let mut bad = vec![
        flipped(0),
        flipped(63),
        own[..63].to_string(),
        format!("{own}0"),
        own.to_uppercase(),
        "0".repeat(64),
        "log-1".into(),
        String::new(),
        // A cursor is not a reference.
        mine.next.clone().unwrap(),
    ];
    for page in [foreign, colleague] {
        bad.extend(page.logs.iter().map(|m| m.reference.clone()));
        bad.extend(page.next.clone());
    }
    for handle in &bad {
        let fetched = bytes(&fetch(&logs, ALPHA, handle).await);
        assert_eq!(fetched, not_found, "{handle}");
        if Some(handle) != mine.next.as_ref() {
            let paged = bytes(&next(&logs, ALPHA, handle).await);
            assert_eq!(paged, not_found, "{handle}");
        }
    }
    assert_eq!(bytes(&next(&logs, ALPHA, own).await), not_found);
    // None of them cost a store read, unlike the caller's own deleted record.
    assert_eq!(store.take(), []);

    // Each still works for the one it was issued to.
    for (token, page) in [(ALPHA, mine), (BRAVO, foreign), (ALPHA_OTHER, colleague)] {
        let first = &page.logs[0];
        let fetched = fetch(&logs, token, &first.reference).await;
        assert_eq!(fetched.as_ref(), Ok(first));
        assert!(next(&logs, token, page.next.as_ref().unwrap())
            .await
            .is_ok());
    }
    // It names the subject, not the credential, and opens nothing by itself.
    assert!(fetch(&logs, ALPHA_SECOND, own).await.is_ok());
    assert_eq!(fetch(&logs, ALPHA_STATUS, own).await, Err(Refusal::Denied));
}

#[tokio::test]
async fn a_reference_is_bound_to_its_signal() {
    let (memory, authority) = world().await;
    let logs = Retrieval::new(&memory, &authority);
    let before = first(&logs, ALPHA, "2").await.unwrap();
    let caller = authority.check(ALPHA, Right::ReadLogMetadata).unwrap();
    let reference = &before.logs[0].reference;
    let target = logs.target(&caller, Signal::Logs, reference).unwrap();
    let spans = logs.target(&caller, Signal::Spans, reference);
    assert_eq!(spans, Err(Refusal::NotFound));
    let as_span = logs.issue(&caller, Signal::Spans, target);
    assert_ne!(&as_span.handle, reference);

    // A span with a log's ID and time is not another version of the log.
    let span = Row {
        id: RecordId::new("log-1").unwrap(),
        data: Data::Span(Box::new(SpanData {
            resource: None,
            scope: None,
            resource_schema_url: String::new(),
            scope_schema_url: String::new(),
            span: Span {
                start_time_unix_nano: T,
                ..Span::default()
            },
        })),
    };
    write(&memory, "alpha", &[span]).await;
    assert_eq!(first(&logs, ALPHA, "2").await.as_ref(), Ok(&before));
    assert!(fetch(&logs, ALPHA, reference).await.is_ok());
}

#[tokio::test]
async fn ambiguous_stale_and_deleted_records_are_withheld() {
    let (memory, authority) = world().await;
    let logs = Retrieval::new(&memory, &authority);
    let before = first(&logs, ALPHA, "5").await.unwrap();
    let mut far = log("log-2", 1, 3);
    if let Data::Log(log) = &mut far.data {
        log.record.time_unix_nano = T + 10 * MAX_WINDOW_NS;
    }
    // A second version at the same time, and one far outside the window asked for.
    write(&memory, "alpha", &[log("log-1", 0, 3), far]).await;
    // Another version alone, and nothing at all.
    delete(&memory, "alpha", &["log-3", "log-4"]).await;
    write(&memory, "alpha", &[log("log-3", 2, 3)]).await;
    // A repeat of the same version is not another one.
    write(&memory, "alpha", &[log("log-5", 4, ALPHA_SEVERITY)]).await;

    let after = first(&logs, ALPHA, "5").await.unwrap();
    assert_eq!(seen(&after), [(2, Some(3)), (4, Some(9))]);
    assert_eq!(after.withheld, 2);
    for old in &before.logs[..4] {
        let fetched = fetch(&logs, ALPHA, &old.reference).await;
        assert_eq!(fetched, Err(Refusal::NotFound), "{old:?}");
    }
    for now in &after.logs {
        assert_eq!(fetch(&logs, ALPHA, &now.reference).await.as_ref(), Ok(now));
    }
    assert_eq!(after.logs[1], before.logs[4]);
    assert_ne!(after.logs[0].reference, before.logs[2].reference);
    // The other tenant's records of the same IDs are as sound as before.
    let bravo = first(&logs, BRAVO, "5").await.unwrap();
    assert_eq!((bravo.logs.len(), bravo.withheld), (5, 0));

    // Nothing remembers a deletion: the very same version written again is found
    // by its old reference.
    let same = log("log-4", 3, ALPHA_SEVERITY);
    write(&memory, "alpha", &[same]).await;
    let old = &before.logs[3];
    assert_eq!(fetch(&logs, ALPHA, &old.reference).await.as_ref(), Ok(old));
}

/// The authority changes before a request, or during any of its store reads. The
/// request ends there: no further read, no reply and no new handle.
#[tokio::test]
async fn a_lost_right_stops_every_page_fetch_and_release() {
    let changes: [(&str, Change, Refusal); 5] = [
        (
            "grant withdrawn",
            |a| a.withdraw(&tenant("alpha"), "reader", Right::ReadLogMetadata),
            Refusal::Denied,
        ),
        (
            "scope narrowed",
            |a| a.narrow(ALPHA, vec![Right::ReadStatus]),
            Refusal::Denied,
        ),
        ("credential revoked", |a| a.revoke(ALPHA), Refusal::Denied),
        ("credential expired", |a| a.set_time(LATER), Refusal::Denied),
        ("authority down", |a| a.set_down(true), Refusal::Unavailable),
    ];
    // Reads: the page and each of its records, or the one record. The ninth page
    // of a crowded moment only finds that it cannot go on.
    const CROWDED: &str = "ninth page";
    for (step, reads) in [
        ("first page", 5),
        ("next page", 3),
        (CROWDED, 1),
        ("fetch", 1),
    ] {
        for (what, change, refusal) in changes {
            for nth in 0..=reads + 1 {
                let (mut memory, authority) = world().await;
                if step == CROWDED {
                    memory = Memory::default();
                    write(&memory, "alpha", &crowd(SCAN + 1)).await;
                }
                let store = Watched::new(&memory, &authority);
                let logs = Retrieval::new(&store, &authority);
                let mut page = first(&logs, ALPHA, "2").await.unwrap();
                if step == CROWDED {
                    for _ in 2..=8 {
                        let cursor = page.next.unwrap();
                        page = next(&logs, ALPHA, &cursor).await.unwrap();
                    }
                }
                let issued = logs.issued.lock().unwrap().clone();
                store.take();
                *store.during.lock().unwrap() = Some((nth, change));
                if nth == 0 {
                    change(&authority);
                }
                let reply = match step {
                    "first page" => bytes(&first(&logs, ALPHA, "4").await),
                    "next page" | CROWDED => {
                        bytes(&next(&logs, ALPHA, page.next.as_ref().unwrap()).await)
                    }
                    _ => bytes(&fetch(&logs, ALPHA, &page.logs[0].reference).await),
                };
                let made = store.take().len();
                if nth > reads {
                    // Nothing changed in time, so the request is answered.
                    if step == CROWDED {
                        assert_eq!(reply, bytes::<()>(&Err(Refusal::TooBroad)));
                    } else {
                        assert!(reply.starts_with(br#"{"Ok""#), "{step}");
                    }
                    assert_eq!(made, reads, "{step}");
                    continue;
                }
                let refused = bytes::<()>(&Err(refusal));
                assert_eq!(reply, refused, "{step}, {what} in read {nth}");
                assert_eq!(made, nth, "{step}, {what} in read {nth}");
                assert_eq!(*logs.issued.lock().unwrap(), issued, "{step}, {what}");
            }
        }
    }
}

/// A credential moved to another tenant or subject does not carry a request over.
#[tokio::test]
async fn a_request_ends_as_the_caller_it_began_as() {
    let (memory, authority) = world().await;
    let store = Watched::new(&memory, &authority);
    let logs = Retrieval::new(&store, &authority);
    *store.during.lock().unwrap() = Some((1, |a| {
        let credential = Credential {
            kind: Kind::ServiceAccount,
            tenant: tenant("bravo"),
            subject: "reader",
            scope: vec![Right::ReadLogMetadata],
            expires: LATER,
        };
        a.add(ALPHA, credential);
    }));
    assert_eq!(first(&logs, ALPHA, "2").await, Err(Refusal::Denied));
    assert_eq!(store.take().len(), 1);
}

#[tokio::test]
async fn an_unavailable_authority_or_store_says_nothing_about_the_target() {
    let (memory, authority) = world().await;
    let logs = Retrieval::new(&memory, &authority);
    let own = first(&logs, ALPHA, "2").await.unwrap().logs.remove(0);
    let foreign = first(&logs, BRAVO, "2").await.unwrap().logs.remove(0);
    authority.set_down(true);
    for reference in [&own.reference, &foreign.reference, "made up"] {
        let fetched = fetch(&logs, ALPHA, reference).await;
        assert_eq!(fetched, Err(Refusal::Unavailable));
    }
    authority.set_down(false);
    assert_eq!(fetch(&logs, ALPHA, &own.reference).await, Ok(own));

    // The store's own words stay inside.
    let failing = Failing(&memory);
    let logs = Retrieval::new(&failing, &authority);
    let reply = bytes(&first(&logs, ALPHA, "2").await);
    assert_eq!(reply, br#"{"Err":"Unavailable"}"#);
}

struct Failing<'a>(&'a Memory);

impl Adapter for Failing<'_> {
    fn declarations(&self) -> Declarations {
        self.0.declarations()
    }

    async fn write(&self, _: Call<'_>, _: &BatchId, _: &[Row]) -> Result<(), StoreError> {
        Err(StoreError::Unavailable("canary".into()))
    }

    async fn time_range(
        &self,
        _: Call<'_>,
        _: Signal,
        _: Window,
        _: usize,
    ) -> Result<Page, StoreError> {
        Err(StoreError::Unavailable("canary".into()))
    }

    async fn trace(
        &self,
        _: Call<'_>,
        _: Signal,
        _: TraceId,
        _: Window,
        _: usize,
    ) -> Result<Page, StoreError> {
        Err(StoreError::Unavailable("canary".into()))
    }

    async fn record(
        &self,
        _: Call<'_>,
        _: Signal,
        _: &RecordId,
        _: Window,
        _: usize,
    ) -> Result<Page, StoreError> {
        Err(StoreError::Unavailable("canary".into()))
    }
}

/// Everything alpha can observe through the fixture, what it cost the store, and
/// the store's own count for alpha, which the fixture does not offer to callers.
#[derive(Debug, PartialEq)]
struct View {
    pages: Vec<LogPage>,
    replies: Vec<Vec<u8>>,
    reads: Vec<Read>,
    counted: AggregateResult,
}

async fn view(memory: &Memory, authority: &Authority) -> View {
    let store = Watched::new(memory, authority);
    let logs = Retrieval::new(&store, authority);
    let start = first(&logs, ALPHA, "2").await.unwrap();
    let pages = walk(&logs, ALPHA, start).await;
    let mut replies: Vec<_> = pages.iter().map(|p| bytes(&Ok(p))).collect();
    for metadata in pages.iter().flat_map(|p| &p.logs) {
        replies.push(bytes(&fetch(&logs, ALPHA, &metadata.reference).await));
    }
    let query = AggregateQuery::TimeBuckets { width_ns: 1 };
    let alpha = tenant("alpha");
    let counted = memory.aggregate(Call::new(&alpha), Signal::Logs, query, EVER);
    View {
        replies,
        reads: store.take(),
        counted: counted.await.unwrap(),
        pages,
    }
}

/// More rows than a page may read, at the times and under the IDs alpha uses.
fn flood() -> Vec<Row> {
    let row = |n: usize| log(IDS[n % 5], (n % 5) as u64, 1 + (n % 24) as i32);
    let mut rows: Vec<_> = (0..4 * SCAN).map(row).collect();
    rows.extend((0..4 * SCAN).map(|n| log(&format!("log-0-{n}"), 1, 5)));
    rows
}

#[tokio::test]
async fn another_tenants_activity_changes_nothing() {
    let (memory, authority) = world().await;
    let before = view(&memory, &authority).await;
    assert_eq!(before.pages.len(), 3);
    assert!(before.reads.iter().all(|r| r.tenant == tenant("alpha")));

    // Bravo writes while alpha is between two pages, reads and is refused.
    let logs = Retrieval::new(&memory, &authority);
    let start = first(&logs, ALPHA, "2").await.unwrap();
    write(&memory, "bravo", &flood()).await;
    assert_eq!(first(&logs, BRAVO, "2").await.unwrap().withheld, 1);
    assert_eq!(walk(&logs, ALPHA, start.clone()).await, before.pages);
    assert_eq!(view(&memory, &authority).await, before);
    delete(&memory, "bravo", &IDS).await;
    assert_eq!(walk(&logs, ALPHA, start).await, before.pages);
    assert_eq!(view(&memory, &authority).await, before);
    authority.withdraw(&tenant("bravo"), "reader", Right::ReadLogMetadata);
    authority.revoke(BRAVO);
    assert_eq!(view(&memory, &authority).await, before);

    // The same comparison does show a single write of alpha's own.
    write(&memory, "alpha", &[log("log-6", 5, 9)]).await;
    let after = view(&memory, &authority).await;
    assert_ne!(after.pages, before.pages);
    assert_ne!(after.reads, before.reads);
    assert_ne!(after.counted, before.counted);
}

/// Records that share one time.
fn crowd(count: usize) -> Vec<Row> {
    let row = |n| log(&format!("log-{n:02}"), 0, ALPHA_SEVERITY);
    (0..count).map(row).collect()
}

/// A tenant's own rows do count against what a page may read, and running out is
/// said, not passed off as the end.
#[tokio::test]
async fn a_page_reads_a_bounded_number_of_rows() {
    let authority = authority();
    for (stored, refused) in [(SCAN, false), (SCAN + 1, true)] {
        let memory = Memory::default();
        write(&memory, "alpha", &crowd(stored)).await;
        let store = Watched::new(&memory, &authority);
        let logs = Retrieval::new(&store, &authority);
        let mut page = first(&logs, ALPHA, "2").await;
        let mut found = 0;
        while let Ok(LogPage {
            logs: rows,
            next: more,
            ..
        }) = &page
        {
            found += rows.len();
            let Some(cursor) = more else { break };
            page = next(&logs, ALPHA, cursor).await;
        }
        assert_eq!(found, SCAN);
        assert_eq!(page.err(), refused.then_some(Refusal::TooBroad));
        assert!(store.take().iter().all(|r| r.rows <= SCAN));
    }
}

/// A check of its own, which runs none of the tests above: over a store that
/// forgets the tenant filter, alpha's page shows bravo's record and withholds
/// some of alpha's.
#[tokio::test]
async fn a_store_that_drops_the_tenant_filter_is_caught() {
    let (memory, authority) = (Memory::default(), authority());
    let broken = Broken::new(&memory, Fault::DropsTenantFilter);
    fill(&broken).await;
    write(&broken, "bravo", &[log("log-0", 0, BRAVO_SEVERITY)]).await;
    let [good, bad] = [
        first(&Retrieval::new(&memory, &authority), ALPHA, "5").await,
        first(&Retrieval::new(&broken, &authority), ALPHA, "5").await,
    ]
    .map(Result::unwrap);
    assert!(!seen(&good).contains(&(0, Some(17))));
    assert!(seen(&bad).contains(&(0, Some(17))));
    assert_eq!((good.withheld, bad.withheld > 0), (0, true));
}
