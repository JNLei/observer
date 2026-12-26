//! The shared adapter suite. Every adapter runs the same checks; a check for a
//! capability the adapter does not declare asserts the typed refusal. A declared
//! capability that the suite cannot yet check fails, and a declaration it cannot
//! prove is reported unverified. Neither counts as a pass.
//!
//! Records come from the TEST-062 corpus and are compared twice: typed values
//! against what was written, and `p1-bench`'s reconciler against the corpus
//! regenerated from its seed. Rows are collapsed by record ID before counting;
//! only an adapter that declares batch dedup is held to the number of rows a
//! query returns. An adapter whose writes are not visible on success is given
//! time to show them.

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
use std::cell::Cell;
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::time::{sleep, Instant};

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

pub const CHECKS: [&str; 15] = [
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
    "durability",
];

/// Run last: it stops the store under the others.
pub const RESTART_CHECK: &str = "restart";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Verdict {
    Pass,
    Fail,
    /// The adapter declares something this suite cannot prove.
    Unverified,
}

/// What a check saw go wrong, where it can say. A store that returns an error
/// has none, so a dead store cannot look like the fault a check is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Cause {
    ExtraRows,
    MissingRows,
    NotVisible,
    /// The truncation flag was wrong.
    Truncation,
    Unproven,
}

#[derive(Debug)]
struct Finding {
    cause: Cause,
    message: String,
}

impl std::fmt::Display for Finding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Finding {}

fn finding(cause: Cause, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(Finding {
        cause,
        message: message.into(),
    })
}

#[derive(Debug, Serialize)]
pub struct Outcome {
    pub check: &'static str,
    pub verdict: Verdict,
    pub cause: Option<Cause>,
    pub detail: String,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub declarations: Declarations,
    pub outcomes: Vec<Outcome>,
}

impl Report {
    /// Every check ran and passed; an unverified one did not.
    pub fn passed(&self) -> bool {
        self.outcomes.iter().all(|o| o.verdict == Verdict::Pass)
    }
}

const RUN: &str = "storage";
const HOUR_NS: u64 = 3_600_000_000_000;
const LIMIT: usize = 1000;
const SETTLE_WAIT: Duration = Duration::from_secs(30);

struct Suite<'a, A: Adapter> {
    adapter: &'a A,
    config: &'a Config,
    /// The longest an acknowledged write has taken to appear.
    lag: Cell<Duration>,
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

    /// Write, and return once a query can see the rows.
    async fn write(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        self.send(tenant, rows).await?;
        self.settle(tenant, rows).await
    }

    async fn send(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        for batch in rows.chunks(50) {
            self.adapter
                .write(Call::new(tenant), batch)
                .await
                .context("write")?;
        }
        Ok(())
    }

    fn visible_on_success(&self) -> bool {
        self.adapter.declarations().visible_on_success
    }

    /// Wait for committed rows to appear, unless the adapter says they already
    /// have. `visibility` holds an adapter to that claim.
    async fn settle(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        if self.visible_on_success() {
            return Ok(());
        }
        let started = Instant::now();
        loop {
            let seen = self
                .adapter
                .time_range(Call::new(tenant), Signal::Logs, self.everything(), LIMIT)
                .await
                .context("waiting for a write")?
                .rows;
            if rows
                .iter()
                .all(|r| seen.iter().any(|s| s.id == r.id && s.data == r.data))
            {
                self.lag.set(self.lag.get().max(started.elapsed()));
                return Ok(());
            }
            if started.elapsed() > SETTLE_WAIT {
                return Err(finding(Cause::MissingRows, "a write never became visible"));
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Before asserting that a late adapter did not add a row: wait longer than
    /// it has been seen to take. It cannot prove the row never arrives.
    async fn drain(&self) {
        if !self.visible_on_success() {
            sleep((2 * self.lag.get()).max(Duration::from_millis(500))).await;
        }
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
        untruncated(page)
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
        untruncated(page)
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
            // Loki rewrites U+FFFD in a column unless the adapter guards it.
            edit(2, vec![text("gen_ai.tool.name", "caf\u{fffd} \\ \\uFFFD")]),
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
        self.drain().await;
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
        self.settle(&tenant, &written).await?;
        let committed = logical(self.all(&tenant).await?.rows);
        same(&written, &committed).context("before the retry")?;
        self.write(&tenant, &written).await?;
        self.drain().await;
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
        let stored = logical(self.all(&tenant).await?.rows);
        same(&[one, twin], &stored)?;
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

    /// A long trace, then the same lookup under a limit and a window.
    async fn trace_lookup(&self) -> Result<String> {
        let tenant = self.tenant("trace")?;
        let mut written = self.rows(Corpus::default(), "a", 125)?;
        let shared = trace_of(&written[1])?;
        for row in &mut written[2..121] {
            if let Data::Log(log) = &mut row.data {
                log.record.trace_id = shared.0.to_vec();
            }
        }
        self.write(&tenant, &written).await?;
        let long = &written[1..121];
        same(long, &self.by_trace(&tenant, shared).await?).context("shared trace")?;
        let single = self.by_trace(&tenant, trace_of(&written[0])?).await?;
        same(&written[..1], &single).context("single-record trace")?;
        let unknown = self.by_trace(&tenant, TraceId([9; 16])).await?;
        ensure!(
            unknown.is_empty(),
            "unknown trace returned {}",
            unknown.len()
        );
        let at = |index: usize| written[index].data.time_ns();
        let ask = |window, limit| {
            self.adapter
                .trace(Call::new(&tenant), Signal::Logs, shared, window, limit)
        };
        let short = ask(self.everything(), 5).await?;
        page_is(short, &long[..5], true).context("limit 5 of 120")?;
        let exact = ask(self.everything(), 120).await?;
        page_is(exact, long, false).context("limit 120 of 120")?;
        let window = Window {
            start_ns: at(10),
            end_ns: at(20),
        };
        let inner = ask(window, LIMIT).await?;
        page_is(inner, &written[10..20], false).context("window inside the trace")?;
        Ok("a 120-record trace, its limit and window, and unknown IDs".into())
    }

    /// Two versions of one record ID, which are both kept (spec 27.7), give the
    /// lookup something to truncate and to leave outside a window.
    async fn record_lookup(&self) -> Result<String> {
        let tenant = self.tenant("record")?;
        let written = self.rows(Corpus::default(), "a", 8)?;
        self.write(&tenant, &written).await?;
        let mut changed = written[4].clone();
        if let Data::Log(log) = &mut changed.data {
            log.record.time_unix_nano += 500;
        }
        self.write(&tenant, std::slice::from_ref(&changed)).await?;
        let versions = [written[4].clone(), changed];
        let id = &versions[0].id;
        same(&versions, &self.by_id(&tenant, id).await?)?;
        let unknown = self.by_id(&tenant, &RecordId::new("log-99")?).await?;
        ensure!(unknown.is_empty(), "unknown ID returned {}", unknown.len());
        let ask = |window, limit| {
            self.adapter
                .record(Call::new(&tenant), Signal::Logs, id, window, limit)
        };
        let short = ask(self.everything(), 1).await?;
        page_is(short, &versions[..1], true).context("limit 1 of 2")?;
        let exact = ask(self.everything(), 2).await?;
        page_is(exact, &versions, false).context("limit 2 of 2")?;
        let later = Window {
            start_ns: versions[0].data.time_ns() + 1,
            ..self.everything()
        };
        let found = ask(later, LIMIT).await?;
        page_is(found, &versions[1..], false).context("window after the first")?;
        let earlier = Window {
            end_ns: versions[1].data.time_ns(),
            ..self.everything()
        };
        let found = ask(earlier, LIMIT).await?;
        page_is(found, &versions[..1], false).context("window ending at the second")?;
        Ok("known and unknown IDs, two versions, limit and window".into())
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
        let declared = self.visible_on_success();
        self.adapter.write(Call::new(&tenant), &written).await?;
        let replied = Instant::now();
        loop {
            let stored = logical(self.all(&tenant).await?.rows);
            if stored.len() >= written.len() {
                same(&written, &stored)?;
                return Ok(format!(
                    "declared {declared}; complete {} ms after the reply",
                    replied.elapsed().as_millis()
                ));
            }
            if declared {
                let message = format!(
                    "declared visible on success, first query saw {} of {}",
                    stored.len(),
                    written.len()
                );
                return Err(finding(Cause::NotVisible, message));
            }
            ensure!(replied.elapsed() < SETTLE_WAIT, "never became visible");
            sleep(Duration::from_millis(100)).await;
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
            "a 1 ms limit ends a query as TimedOut; the declared maximum is not exercised"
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
        self.drain().await;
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
        self.drain().await;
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
        self.drain().await;
        same(&written, &self.by_id(&tenant, id).await?).context("after delete")?;
        Ok("spans, aggregate and deletion refused".into())
    }

    /// Only the claim: `restart` kills a process, which keeps the operating
    /// system's cache, so no check here can tell a synced write from an unsynced
    /// one. The round trip first means a dead store fails instead.
    async fn durability(&self) -> Result<String> {
        let tenant = self.tenant("durable")?;
        let written = self.rows(Corpus::default(), "a", 2)?;
        self.write(&tenant, &written).await?;
        same(&written, &logical(self.all(&tenant).await?.rows))?;
        if self.adapter.declarations().synced_before_ack {
            return Err(finding(
                Cause::Unproven,
                "declares a write synced before the reply; this suite cannot prove it",
            ));
        }
        Ok("no sync before the reply is claimed".into())
    }

    async fn restart<H: Harness>(&self, harness: &mut H) -> Result<String> {
        let tenant = self.tenant("restart")?;
        let written = self.rows(Corpus::default(), "a", 40)?;
        // Killed straight after the last reply, before any wait to see the rows.
        self.send(&tenant, &written).await?;
        harness.restart().await?;
        self.settle(&tenant, &written).await?;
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

/// The logical rows of a lookup that had room for every match.
fn untruncated(page: Page) -> Result<Vec<StoredRow>> {
    if page.truncated {
        return Err(finding(Cause::Truncation, "unexpectedly truncated"));
    }
    Ok(logical(page.rows))
}

/// A page holding exactly `written`, and saying whether more matched.
fn page_is(page: Page, written: &[Row], truncated: bool) -> Result<()> {
    same(written, &logical(page.rows))?;
    if page.truncated != truncated {
        let message = format!("truncated should be {truncated}");
        return Err(finding(Cause::Truncation, message));
    }
    Ok(())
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
    if stored.len() != expected.len() || want != got {
        let missing: Vec<_> = want.difference(&got).take(5).collect();
        let unexpected: Vec<_> = got.difference(&want).take(5).collect();
        let message = format!(
            "expected {} rows, got {}; missing {missing:?}; unexpected {unexpected:?}",
            expected.len(),
            stored.len(),
        );
        let cause = if missing.is_empty() && stored.len() > expected.len() {
            Cause::ExtraRows
        } else {
            Cause::MissingRows
        };
        return Err(finding(cause, message));
    }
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
    let suite = Suite {
        adapter,
        config,
        lag: Cell::default(),
    };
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
            "durability" => suite.durability().await,
            RESTART_CHECK => suite.restart(harness).await,
            _ => Err(anyhow!("no such check")),
        };
        let (verdict, cause, detail) = match result {
            Ok(detail) => (Verdict::Pass, None, detail),
            Err(error) => {
                let cause = error.downcast_ref::<Finding>().map(|f| f.cause);
                let verdict = if cause == Some(Cause::Unproven) {
                    Verdict::Unverified
                } else {
                    Verdict::Fail
                };
                (verdict, cause, format!("{error:#}"))
            }
        };
        outcomes.push(Outcome {
            check,
            verdict,
            cause,
            detail,
        });
    }
    Report {
        declarations: adapter.declarations(),
        outcomes,
    }
}
