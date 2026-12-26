//! The shared adapter suite. Every adapter runs the same checks; a check for a
//! capability the adapter does not declare asserts the typed refusal. A declared
//! capability that the suite cannot yet check fails, so nothing is skipped.
//!
//! Records come from the TEST-062 corpus and are compared twice: typed values
//! against what was written, and `p1-bench`'s reconciler against the corpus
//! regenerated from its seed. Rows are collapsed by record ID before counting;
//! only an adapter that declares batch dedup is held to a physical row count.

use crate::contract::{
    Adapter, Aggregate, Call, Capability, Data, Declarations, LogData, Page, RecordId, Row, Signal,
    SpanData, StoreError, StoredRow, TenantId, TraceId, Window,
};
use crate::promote::{promote, Field};
use anyhow::{anyhow, ensure, Context, Result};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue, KeyValue};
use p1_bench::record::{self, Corpus};
use p1_bench::{reconcile, wire};
use prost::Message;
use serde::Serialize;
use std::collections::BTreeSet;
use std::time::Duration;

/// What the suite needs from the running store besides the adapter.
#[allow(async_fn_in_trait)]
pub trait Harness {
    /// Kill the store without warning and start it again over the same data.
    async fn restart(&mut self) -> Result<()>;

    /// While on, the next write that reaches the store is carried out and its
    /// reply is lost.
    fn set_reply_loss(&mut self, on: bool);
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Prefix of every tenant this run writes, so runs do not see each other.
    pub namespace: String,
    pub seed: u64,
    /// Added to the corpus's near-1970 times.
    pub time_base_ns: u64,
}

pub const CHECKS: [&str; 14] = [
    "round_trip",
    "promoted_fields",
    "replay",
    "lost_reply",
    "identical_records",
    "time_range",
    "large_page",
    "late_arrival",
    "trace_lookup",
    "record_lookup",
    "tenant_isolation",
    "visibility",
    "time_limit",
    "unsupported",
];

/// Run last: it stops the store under the others.
pub const RESTART_CHECK: &str = "restart";

#[derive(Debug, Serialize)]
pub struct Outcome {
    pub check: &'static str,
    pub passed: bool,
    pub detail: String,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub declarations: Declarations,
    pub outcomes: Vec<Outcome>,
}

impl Report {
    pub fn failed(&self) -> Vec<&'static str> {
        self.outcomes
            .iter()
            .filter(|o| !o.passed)
            .map(|o| o.check)
            .collect()
    }
}

const RUN: &str = "storage";
const HOUR_NS: u64 = 3_600_000_000_000;
const LIMIT: usize = 1000;

struct Suite<'a, A: Adapter> {
    adapter: &'a A,
    config: &'a Config,
}

impl<A: Adapter> Suite<'_, A> {
    fn tenant(&self, name: &str) -> Result<TenantId> {
        Ok(TenantId::new(format!("{}-{name}", self.config.namespace))?)
    }

    /// A window holding the whole corpus, including a late record.
    fn everything(&self) -> Window {
        Window {
            start_ns: self.config.time_base_ns.saturating_sub(40 * HOUR_NS),
            end_ns: self.config.time_base_ns.saturating_add(HOUR_NS / 2),
        }
    }

    /// Corpus log records `1..=count` of corpus tenant `owner`, decoded from the
    /// generator's own OTLP request. Record IDs are the same for every tenant,
    /// as trace and span IDs already are.
    fn rows(&self, corpus: Corpus, owner: &str, count: u64) -> Result<Vec<Row>> {
        (1..=count)
            .map(|seq| {
                let mut log = record::log_record(corpus, self.config.seed, owner, seq, RUN);
                record::rebase_log(&mut log, self.config.time_base_ns);
                let request = ExportLogsServiceRequest::decode(
                    wire::encode_logs_request(vec![log]).as_slice(),
                )?;
                let mut group = request.resource_logs.into_iter().next().context("group")?;
                let mut scope = group.scope_logs.pop().context("scope")?;
                Ok(Row {
                    id: RecordId::new(format!("log-{seq}"))?,
                    data: Data::Log(Box::new(LogData {
                        resource: group.resource,
                        scope: scope.scope,
                        resource_schema_url: group.schema_url,
                        scope_schema_url: scope.schema_url,
                        record: scope.log_records.pop().context("record")?,
                    })),
                })
            })
            .collect()
    }

    async fn write(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        for batch in rows.chunks(50) {
            self.adapter
                .write(Call::new(tenant), batch)
                .await
                .context("write")?;
        }
        Ok(())
    }

    async fn all(&self, tenant: &TenantId) -> Result<Page> {
        let page = self
            .adapter
            .time_range(Call::new(tenant), Signal::Logs, self.everything(), LIMIT)
            .await
            .context("time range")?;
        ensure!(!page.truncated, "unexpectedly truncated");
        Ok(page)
    }

    async fn by_id(&self, tenant: &TenantId, id: &RecordId) -> Result<Vec<StoredRow>> {
        let page = self
            .adapter
            .record(
                Call::new(tenant),
                Signal::Logs,
                id,
                self.everything(),
                LIMIT,
            )
            .await
            .context("record lookup")?;
        Ok(logical(page.rows))
    }

    async fn by_trace(&self, tenant: &TenantId, trace: TraceId) -> Result<Vec<StoredRow>> {
        let page = self
            .adapter
            .trace(
                Call::new(tenant),
                Signal::Logs,
                trace,
                self.everything(),
                LIMIT,
            )
            .await
            .context("trace lookup")?;
        Ok(logical(page.rows))
    }

    /// Ask the corpus reconciler whether `stored` is exactly `owner`'s records
    /// `1..=count`.
    fn reconcile(
        &self,
        corpus: Corpus,
        owner: &str,
        count: u64,
        stored: &[StoredRow],
    ) -> Result<()> {
        let intent = reconcile::Intent {
            tenant: owner.into(),
            signal: "logs".into(),
            first_seq: 1,
            last_seq: count,
        };
        let result = reconcile::ResultLine {
            tenant: owner.into(),
            signal: "logs".into(),
            first_seq: 1,
            last_seq: count,
            http_status: 200,
            rejected: 0,
            outcome: "success".into(),
        };
        let deliveries = stored
            .iter()
            .map(|row| delivery(owner, row))
            .collect::<Result<Vec<_>>>()?;
        let verdict = reconcile::reconcile_rebased(
            self.config.time_base_ns,
            self.config.seed,
            "a0",
            RUN,
            &[intent],
            &[result],
            &deliveries,
            &[],
            corpus,
        );
        for (name, found) in [
            ("missing", &verdict.acked_missing),
            ("corrupt", &verdict.corrupt),
            ("duplicate", &verdict.duplicate_deliveries),
            ("stranded", &verdict.stranded),
            ("foreign run", &verdict.foreign_run),
        ] {
            ensure!(found.is_empty(), "reconcile {name}: {found:?}");
        }
        ensure!(
            verdict.unique_delivered_count == verdict.intent_record_count,
            "reconcile saw {} of {} records",
            verdict.unique_delivered_count,
            verdict.intent_record_count
        );
        Ok(())
    }

    async fn round_trip(&self) -> Result<String> {
        let variants = [
            ("base", Corpus::default()),
            (
                "sparse",
                Corpus {
                    sparse_fields: true,
                    ..Corpus::default()
                },
            ),
            (
                "nested",
                Corpus {
                    nested_secret: true,
                    ..Corpus::default()
                },
            ),
        ];
        for (name, corpus) in variants {
            let tenant = self.tenant(&format!("round-{name}"))?;
            let written = self.rows(corpus, "a", 40)?;
            self.write(&tenant, &written).await?;
            let stored = logical(self.all(&tenant).await?.rows);
            same(&written, &stored).with_context(|| name)?;
            self.reconcile(corpus, "a", 40, &stored)
                .with_context(|| name)?;
        }
        Ok("40 records each of the base, sparse and nested corpus".into())
    }

    async fn promoted_fields(&self) -> Result<String> {
        let tenant = self.tenant("promoted")?;
        let base = self.rows(Corpus::default(), "a", 4)?;
        let edit = |index: usize, attributes: Vec<KeyValue>| {
            let mut row = base[index].clone();
            if let Data::Log(log) = &mut row.data {
                log.record.attributes.extend(attributes);
                if let Some(resource) = &mut log.resource {
                    resource.attributes.extend([
                        text("deployment.environment.name", "prod"),
                        text("service.version", "1.2.3"),
                        text("deployment.id", "d-7"),
                    ]);
                }
            }
            row
        };
        let longest = "v".repeat(256);
        let mut rows = vec![
            edit(
                0,
                vec![
                    text("observer.run.id", "run-1"),
                    text("session.id", "session \"quoted\" \\ é"),
                    text("gen_ai.request.model", &longest),
                    text("gen_ai.tool.name", "search"),
                    text("error.type", ""),
                ],
            ),
            edit(
                1,
                vec![
                    attribute("observer.run.id", Any::IntValue(7)),
                    text("gen_ai.request.model", &format!("{longest}v")),
                ],
            ),
            edit(2, vec![]),
            base[3].clone(),
        ];
        // Nothing to promote at all.
        if let Data::Log(log) = &mut rows[3].data {
            log.resource = None;
            log.record.severity_number = 0;
            log.record.trace_id.clear();
            log.record.span_id.clear();
        }
        self.write(&tenant, &rows).await?;
        let stored = logical(self.all(&tenant).await?.rows);
        same(&rows, &stored)?;
        let by_id = |id: &str| stored.iter().find(|r| r.id.as_str() == id).context("row");
        let full = &by_id("log-1")?.promoted;
        ensure!(full.present().count_ones() == 12, "12 log fields present");
        let wrong = &by_id("log-2")?.promoted;
        ensure!(
            wrong.rejected == Field::RunId.bit() | Field::Model.bit(),
            "rejected mask {}",
            wrong.rejected
        );
        let none = &by_id("log-4")?.promoted;
        ensure!(none.present() == 0 && none.rejected == 0, "absent fields");
        Ok("present, empty, 256-byte, wrong-type, oversize and absent values".into())
    }

    async fn replay(&self) -> Result<String> {
        let tenant = self.tenant("replay")?;
        let written = self.rows(Corpus::default(), "a", 20)?;
        self.write(&tenant, &written).await?;
        self.write(&tenant, &written).await?;
        let page = self.all(&tenant).await?;
        let raw = page.rows.len();
        let stored = logical(page.rows);
        same(&written, &stored)?;
        if self.adapter.declarations().batch_dedup {
            ensure!(raw == written.len(), "declared dedup, {raw} rows returned");
            Ok("the replay added no row".into())
        } else {
            Ok("one logical record per ID; no claim on stored copies".into())
        }
    }

    async fn lost_reply<H: Harness>(&self, harness: &mut H) -> Result<String> {
        let tenant = self.tenant("lost")?;
        let written = self.rows(Corpus::default(), "a", 10)?;
        harness.set_reply_loss(true);
        let first = self.adapter.write(Call::new(&tenant), &written).await;
        harness.set_reply_loss(false);
        ensure!(
            matches!(first, Err(StoreError::Indeterminate(_))),
            "a lost reply must be indeterminate, got {first:?}"
        );
        let committed = logical(self.all(&tenant).await?.rows);
        same(&written, &committed).context("before the retry")?;
        self.write(&tenant, &written).await?;
        let stored = logical(self.all(&tenant).await?.rows);
        same(&written, &stored).context("after the retry")?;
        Ok("indeterminate, committed, and one logical copy after retry".into())
    }

    async fn identical_records(&self) -> Result<String> {
        let tenant = self.tenant("identical")?;
        let one = self.rows(Corpus::default(), "a", 1)?.remove(0);
        let twin = Row {
            id: RecordId::new("twin")?,
            data: one.data.clone(),
        };
        self.write(&tenant, &[one.clone(), twin.clone(), one.clone()])
            .await?;
        let page = self.all(&tenant).await?;
        let raw = page.rows.len();
        let stored = logical(page.rows);
        same(&[one, twin], &stored)?;
        if self.adapter.declarations().batch_dedup {
            ensure!(raw == 2, "declared dedup, {raw} rows returned");
        }
        Ok("equal content under two IDs counts as two".into())
    }

    async fn time_range(&self) -> Result<String> {
        let tenant = self.tenant("range")?;
        let written = self.rows(Corpus::default(), "a", 8)?;
        self.write(&tenant, &written).await?;
        let at = |index: usize| written[index].data.time_ns();
        let ask = |start_ns, end_ns, limit| {
            self.adapter.time_range(
                Call::new(&tenant),
                Signal::Logs,
                Window { start_ns, end_ns },
                limit,
            )
        };
        let inner = ask(at(2), at(6), LIMIT).await?;
        same(&written[2..6], &logical(inner.rows)).context("[3rd, 7th)")?;
        let one = ask(at(0), at(0) + 1, LIMIT).await?;
        same(&written[..1], &logical(one.rows)).context("one nanosecond")?;
        let none = ask(at(7) + 1, at(7) + 1000, LIMIT).await?;
        ensure!(none.rows.is_empty() && !none.truncated, "empty window");
        let short = ask(at(0), at(7) + 1, 3).await?;
        ensure!(short.truncated, "limit 3 of 8 must say truncated");
        same(&written[..3], &short.rows).context("first three")?;
        let exact = ask(at(0), at(7) + 1, 8).await?;
        ensure!(!exact.truncated && exact.rows.len() == 8, "limit 8 of 8");
        let empty = ask(at(0), at(0), LIMIT).await;
        ensure!(
            matches!(empty, Err(StoreError::Invalid(_))),
            "an empty window is refused, got {empty:?}"
        );
        Ok("half-open bounds, ordering and truncation".into())
    }

    /// One page of several megabytes, more than a store's default message size.
    async fn large_page(&self) -> Result<String> {
        let tenant = self.tenant("large")?;
        let written = self.rows(Corpus::default(), "a", LIMIT as u64)?;
        self.write(&tenant, &written).await?;
        let stored = logical(self.all(&tenant).await?.rows);
        same(&written, &stored)?;
        let bytes: usize = written.iter().map(encoded_len).sum();
        ensure!(bytes > 2 << 20, "page of {bytes} record bytes is too small");
        Ok(format!("{LIMIT} rows, {bytes} record bytes in one page"))
    }

    async fn late_arrival(&self) -> Result<String> {
        let tenant = self.tenant("late")?;
        let mut written = self.rows(Corpus::default(), "a", 2)?;
        if let Data::Log(log) = &mut written[1].data {
            log.record.time_unix_nano -= 30 * HOUR_NS;
        }
        self.write(&tenant, &written[..1]).await?;
        self.write(&tenant, &written[1..]).await?;
        let stored = logical(self.all(&tenant).await?.rows);
        written.reverse();
        same(&written, &stored)?;
        Ok("a record 30h behind the newest is stored and ordered".into())
    }

    async fn trace_lookup(&self) -> Result<String> {
        let tenant = self.tenant("trace")?;
        let mut written = self.rows(Corpus::default(), "a", 8)?;
        let shared = trace_of(&written[1])?;
        for index in [3, 5] {
            if let Data::Log(log) = &mut written[index].data {
                log.record.trace_id = shared.0.to_vec();
            }
        }
        self.write(&tenant, &written).await?;
        let expected = [1, 3, 5].map(|i| written[i].clone());
        same(&expected, &self.by_trace(&tenant, shared).await?).context("shared trace")?;
        let single = self.by_trace(&tenant, trace_of(&written[0])?).await?;
        same(&written[..1], &single).context("single-record trace")?;
        let unknown = self.by_trace(&tenant, TraceId([9; 16])).await?;
        ensure!(
            unknown.is_empty(),
            "unknown trace returned {}",
            unknown.len()
        );
        Ok("shared, single and unknown trace IDs".into())
    }

    async fn record_lookup(&self) -> Result<String> {
        let tenant = self.tenant("record")?;
        let written = self.rows(Corpus::default(), "a", 8)?;
        self.write(&tenant, &written).await?;
        same(&written[4..5], &self.by_id(&tenant, &written[4].id).await?)?;
        let unknown = self.by_id(&tenant, &RecordId::new("log-99")?).await?;
        ensure!(unknown.is_empty(), "unknown ID returned {}", unknown.len());
        Ok("known and unknown record IDs".into())
    }

    /// Two tenants with the same record, trace and span IDs, and a third that
    /// wrote nothing.
    async fn tenant_isolation(&self) -> Result<String> {
        let owners = ["a", "b"];
        for owner in owners {
            let rows = self.rows(Corpus::default(), owner, 8)?;
            self.write(&self.tenant(&format!("iso-{owner}"))?, &rows)
                .await?;
        }
        for owner in owners {
            let tenant = self.tenant(&format!("iso-{owner}"))?;
            let own = self.rows(Corpus::default(), owner, 8)?;
            let stored = logical(self.all(&tenant).await?.rows);
            same(&own, &stored).with_context(|| format!("time range as {owner}"))?;
            self.reconcile(Corpus::default(), owner, 8, &stored)?;
            let traced = self.by_trace(&tenant, trace_of(&own[2])?).await?;
            same(&own[2..3], &traced).with_context(|| format!("trace as {owner}"))?;
            let found = self.by_id(&tenant, &own[2].id).await?;
            same(&own[2..3], &found).with_context(|| format!("record as {owner}"))?;
        }
        let bystander = self.tenant("iso-c")?;
        let shared = self.rows(Corpus::default(), "a", 3)?.remove(2);
        ensure!(
            self.all(&bystander).await?.rows.is_empty(),
            "time range as c"
        );
        let traced = self.by_trace(&bystander, trace_of(&shared)?).await?;
        ensure!(traced.is_empty(), "trace as c");
        ensure!(
            self.by_id(&bystander, &shared.id).await?.is_empty(),
            "record as c"
        );
        Ok("time range, trace and record lookups stay inside the tenant".into())
    }

    /// Query once, straight after the reply. A declared guarantee must hold on
    /// that first query; otherwise wait and report how long it took.
    async fn visibility(&self) -> Result<String> {
        let tenant = self.tenant("visible")?;
        let written = self.rows(Corpus::default(), "a", 10)?;
        let declared = self.adapter.declarations().visible_on_success;
        self.adapter.write(Call::new(&tenant), &written).await?;
        let replied = tokio::time::Instant::now();
        loop {
            let stored = logical(self.all(&tenant).await?.rows);
            if stored.len() == written.len() {
                same(&written, &stored)?;
                return Ok(format!(
                    "declared {declared}; complete {} ms after the reply",
                    replied.elapsed().as_millis()
                ));
            }
            ensure!(
                !declared,
                "declared visible on success, first query saw {} of {}",
                stored.len(),
                written.len()
            );
            ensure!(
                replied.elapsed() < Duration::from_secs(30),
                "not visible after 30s"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn time_limit(&self) -> Result<String> {
        let declared = self.adapter.declarations();
        let tenant = self.tenant("limit")?;
        // Enough bytes for the scan behind a lookup to outlast a millisecond.
        let written = self.rows(Corpus::default(), "a", 400)?;
        self.write(&tenant, &written).await?;
        let wanted = &written[6];
        let lookup = |limit| {
            self.adapter.record(
                Call::within(&tenant, limit),
                Signal::Logs,
                &wanted.id,
                self.everything(),
                LIMIT,
            )
        };
        let query = if declared.query_time_limit.is_some() {
            let generous = lookup(Duration::from_secs(10)).await?;
            same(std::slice::from_ref(wanted), &logical(generous.rows))?;
            for attempt in 1..=3 {
                let short = lookup(Duration::from_millis(1)).await;
                ensure!(
                    short == Err(StoreError::TimedOut),
                    "attempt {attempt}: a 1 ms limit gave {:?}",
                    short.map(|page| page.rows.len())
                );
            }
            same(
                std::slice::from_ref(wanted),
                &self.by_id(&tenant, &wanted.id).await?,
            )?;
            "query limit enforced by the store"
        } else {
            refuses(
                lookup(Duration::from_secs(1)).await,
                Capability::QueryTimeLimit,
            )?;
            "query limit refused"
        };
        ensure!(
            declared.write_time_limit.is_none(),
            "the suite has no check for a declared write time limit"
        );
        let other = self.tenant("limit-write")?;
        let refused = self
            .adapter
            .write(Call::within(&other, Duration::from_secs(1)), &written[..1])
            .await;
        refuses(refused, Capability::WriteTimeLimit)?;
        ensure!(
            self.all(&other).await?.rows.is_empty(),
            "a refused write stored a row"
        );
        Ok(format!("{query}; write limit refused"))
    }

    async fn unsupported(&self) -> Result<String> {
        let declared = self.adapter.declarations();
        let tenant = self.tenant("unsupported")?;
        let written = self.rows(Corpus::default(), "a", 1)?;
        self.write(&tenant, &written).await?;
        let id = &written[0].id;
        let call = Call::new(&tenant);

        ensure!(
            declared.signals == [Signal::Logs],
            "the suite only has log checks, declared {:?}",
            declared.signals
        );
        let spans = Capability::Signal(Signal::Spans);
        let span = Row {
            id: RecordId::new("span-1")?,
            data: Data::Span(Box::new(SpanData {
                resource: None,
                scope: None,
                resource_schema_url: String::new(),
                scope_schema_url: String::new(),
                span: record::gen_span(self.config.seed, "a", 1, RUN),
            })),
        };
        // A mixed batch is refused whole.
        let mixed = [written[0].clone(), span];
        let other = self.tenant("unsupported-mixed")?;
        refuses(self.adapter.write(Call::new(&other), &mixed).await, spans)?;
        ensure!(
            self.all(&other).await?.rows.is_empty(),
            "a refused batch stored a row"
        );
        let window = self.everything();
        refuses(
            self.adapter
                .time_range(call, Signal::Spans, window, LIMIT)
                .await,
            spans,
        )?;
        refuses(
            self.adapter
                .trace(call, Signal::Spans, TraceId([1; 16]), window, LIMIT)
                .await,
            spans,
        )?;
        refuses(
            self.adapter
                .record(call, Signal::Spans, id, window, LIMIT)
                .await,
            spans,
        )?;

        ensure!(
            declared.aggregates.is_empty(),
            "the suite has no check for declared aggregates"
        );
        refuses(
            self.adapter
                .aggregate(call, Signal::Logs, Aggregate::Count, Field::Service, window)
                .await,
            Capability::Aggregate(Aggregate::Count),
        )?;
        ensure!(
            declared.deletion.is_none(),
            "the suite has no check for declared deletion"
        );
        refuses(
            self.adapter.delete(call, Signal::Logs, id).await,
            Capability::Deletion,
        )?;
        same(&written, &self.by_id(&tenant, id).await?).context("after delete")?;
        Ok("spans, aggregate and deletion refused".into())
    }

    async fn restart<H: Harness>(&self, harness: &mut H) -> Result<String> {
        let tenant = self.tenant("restart")?;
        let written = self.rows(Corpus::default(), "a", 40)?;
        self.write(&tenant, &written).await?;
        harness.restart().await?;
        let stored = logical(self.all(&tenant).await?.rows);
        same(&written, &stored)?;
        self.reconcile(Corpus::default(), "a", 40, &stored)?;
        Ok("every acknowledged record survived a killed store process".into())
    }
}

fn encoded_len(row: &Row) -> usize {
    match &row.data {
        Data::Log(log) => log.record.encoded_len(),
        Data::Span(span) => span.span.encoded_len(),
    }
}

/// Collapse repeats of one record. Rows that share an ID but differ are a
/// conflict and are all kept.
fn logical(mut rows: Vec<StoredRow>) -> Vec<StoredRow> {
    rows.dedup();
    rows
}

/// `stored` must be exactly `written`, in event time then ID order, with the
/// promoted columns the written records call for.
fn same(written: &[Row], stored: &[StoredRow]) -> Result<()> {
    let mut expected: Vec<&Row> = written.iter().collect();
    expected.sort_by(|a, b| (a.data.time_ns(), &a.id).cmp(&(b.data.time_ns(), &b.id)));
    let ids = |rows: &mut dyn Iterator<Item = &RecordId>| {
        rows.map(|id| id.as_str().to_owned())
            .collect::<BTreeSet<_>>()
    };
    let want = ids(&mut expected.iter().map(|r| &r.id));
    let got = ids(&mut stored.iter().map(|r| &r.id));
    ensure!(
        stored.len() == expected.len() && want == got,
        "expected {} rows, got {}; missing {:?}; unexpected {:?}",
        expected.len(),
        stored.len(),
        want.difference(&got).take(5).collect::<Vec<_>>(),
        got.difference(&want).take(5).collect::<Vec<_>>()
    );
    for (row, found) in expected.iter().zip(stored) {
        let id = row.id.as_str();
        ensure!(found.id == row.id, "order differs at {id}");
        ensure!(found.data == row.data, "{id}: typed record differs");
        ensure!(found.time_ns == row.data.time_ns(), "{id}: time differs");
        ensure!(
            found.promoted == promote(&row.data),
            "{id}: promoted columns differ: {:?}",
            found.promoted
        );
    }
    Ok(())
}

/// A stored row as the reconciler reads a sink delivery.
fn delivery(owner: &str, row: &StoredRow) -> Result<reconcile::Delivery> {
    let Data::Log(log) = &row.data else {
        return Err(anyhow!("not a log"));
    };
    let attribute = |key: &str| {
        log.record
            .attributes
            .iter()
            .find(|a| a.key == key)
            .and_then(|a| a.value.as_ref())
            .and_then(|v| v.value.as_ref())
    };
    let (Some(Any::IntValue(seq)), Some(Any::StringValue(run))) =
        (attribute(record::SEQ_KEY), attribute(record::RUN_KEY))
    else {
        return Err(anyhow!("{}: not a corpus record", row.id.as_str()));
    };
    let scope = log.scope.clone().unwrap_or_default();
    let content = record::canonical_log_content(
        &log.resource.clone().unwrap_or_default().attributes,
        &record::ScopeInfo {
            name: scope.name,
            version: scope.version,
            attributes: scope.attributes,
        },
        &log.resource_schema_url,
        &log.scope_schema_url,
        &log.record,
    );
    Ok(reconcile::Delivery {
        tenant: owner.into(),
        signal: "logs".into(),
        seq: u64::try_from(*seq)?,
        run: run.clone(),
        record_id: Some(row.id.as_str().into()),
        content: content.to_string(),
    })
}

fn trace_of(row: &Row) -> Result<TraceId> {
    let Data::Log(log) = &row.data else {
        return Err(anyhow!("not a log"));
    };
    Ok(TraceId(log.record.trace_id.as_slice().try_into()?))
}

fn refuses<T: std::fmt::Debug>(result: Result<T, StoreError>, wanted: Capability) -> Result<()> {
    match result {
        Err(StoreError::Unsupported(capability)) if capability == wanted => Ok(()),
        other => Err(anyhow!("expected Unsupported({wanted:?}), got {other:?}")),
    }
}

fn attribute(key: &str, value: Any) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue { value: Some(value) }),
        key_strindex: 0,
    }
}

fn text(key: &str, value: &str) -> KeyValue {
    attribute(key, Any::StringValue(value.into()))
}

/// Run every check, each on its own tenants. A failure does not stop the rest.
pub async fn run<A: Adapter, H: Harness>(adapter: &A, harness: &mut H, config: &Config) -> Report {
    let suite = Suite { adapter, config };
    let mut outcomes = Vec::new();
    for check in CHECKS.into_iter().chain([RESTART_CHECK]) {
        harness.set_reply_loss(false);
        let result = match check {
            "round_trip" => suite.round_trip().await,
            "promoted_fields" => suite.promoted_fields().await,
            "replay" => suite.replay().await,
            "lost_reply" => suite.lost_reply(harness).await,
            "identical_records" => suite.identical_records().await,
            "time_range" => suite.time_range().await,
            "large_page" => suite.large_page().await,
            "late_arrival" => suite.late_arrival().await,
            "trace_lookup" => suite.trace_lookup().await,
            "record_lookup" => suite.record_lookup().await,
            "tenant_isolation" => suite.tenant_isolation().await,
            "visibility" => suite.visibility().await,
            "time_limit" => suite.time_limit().await,
            "unsupported" => suite.unsupported().await,
            RESTART_CHECK => suite.restart(harness).await,
            _ => Err(anyhow!("no such check")),
        };
        let (passed, detail) = match result {
            Ok(detail) => (true, detail),
            Err(error) => (false, format!("{error:#}")),
        };
        outcomes.push(Outcome {
            check,
            passed,
            detail,
        });
    }
    Report {
        declarations: adapter.declarations(),
        outcomes,
    }
}
