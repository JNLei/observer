# TEST-006, first slice: log metadata and references in a private fixture

**Status: the fixture's tests pass. TEST-006 is not complete, and nothing here
closes it.** The code is compiled for tests only
([`benchmarks/storage/src/retrieval/`](../../benchmarks/storage/src/retrieval/mod.rs)).
It adds no route, permission, schema or SDK, holds no real credential or data, and
selects no engine. Issue [#71](https://github.com/JNLei/observer/issues/71).

Scope: spec 9.1 and the reauthorization of references; REQ-008, 015, 016, 018 and
032; ADR-026 for the live check it imitates; TEST-006 in part.

## Run it

```sh
cargo test --offline --locked -p storage-bench --lib retrieval::
```

It needs no store, network or port, and runs in under a second once built. Drop
`--offline` if the dependencies have not been fetched.

## What it is

A query over a bounded `time_range` and a fetch by reference, on the in-memory
adapter. The owner approved this for synthetic service accounts only, by an explicit
grant in a tenant that nobody holds by default.

- **Who.** The tenant and subject come from the credential. A caller must be a
  service account, hold the log metadata grant in that tenant, and have it in its
  credential's scope. The right to read status gives nothing here, and tasks and
  humans are refused even when they hold the grant and the scope.
- **When.** All of that is read again before each store read and before the reply
  is released. If it no longer holds, or the authority cannot answer, there is no
  reply, no further read and no new reference.
- **What.** A reference, the event time and the severity number. No body, attribute,
  record ID or name.
- **References.** A keyed digest over tenant, subject, signal, record ID and a digest
  of the whole record. It works only for the subject it was issued to, and only with
  a live grant. Page cursors are made and bound the same way.
- **Versions.** A record is shown and resolved only while it has exactly one version.
  A query counts the pairs of time and record ID it left out, all the caller's own, so
  a record with versions at two times can count twice; a fetch says not found.

## What the tests show

| Test in `retrieval/tests.rs` | Shown on the fixture |
| --- | --- |
| `each_subject_reads_and_resolves_only_its_own_colliding_records` | Same record IDs, times and subject name in two tenants, one record the same to the last byte: each subject reads and resolves its own five, whole or in pages |
| `only_a_scoped_service_account_with_the_grant_may_read` | Working credentials with status only, no grant, no scope, a grant in the other tenant, a task and a human are refused alike, also with a valid reference or cursor in hand, and before any store read |
| `a_caller_cannot_choose_its_tenant_or_rights_or_an_unbounded_query` | Naming a tenant, subject or scope is refused, the caller's own included; so are a missing, empty or too long window, a page size out of range, and a cursor with another window |
| `replies_hold_minimal_metadata_only` | The exact fields; nothing else that was stored appears |
| `foreign_forged_and_missing_references_look_the_same` | One identical reply, byte for byte, for references of another tenant, of another subject, made up, and to the caller's deleted record |
| `a_reference_is_bound_to_its_signal` | A log's reference is unknown for spans, and a span with the log's ID changes nothing |
| `ambiguous_stale_and_deleted_records_are_withheld` | Two versions at one time or hours apart, a replaced version and a deleted record, each without effect on the other tenant's |
| `a_lost_right_stops_every_page_fetch_and_release` | Grant withdrawn, scope narrowed, credential revoked or expired, authority down: before the request and during each of its store reads, for a first page, a next page, a page that would be refused as too broad, and a fetch |
| `a_request_ends_as_the_caller_it_began_as` | A credential that changes tenant during a request ends it |
| `an_unavailable_authority_or_store_says_nothing_about_the_target` | The same reply for own, foreign and made up references, and no store message |
| `another_tenants_activity_changes_nothing` | See the next table |
| `a_page_reads_a_bounded_number_of_rows` | Listing a page reads at most 16 rows, plus up to two for each record in it, and running out is an error, not an end |
| `a_store_that_drops_the_tenant_filter_is_caught` | A separate check, not a rerun of the tests above: on the suite's `DropsTenantFilter` control, a page shows the other tenant's record and withholds some of the caller's |

### What another tenant's activity was compared on

The other tenant writes 128 rows under the same IDs and times, between two of the
caller's pages too, then deletes, reads and loses its rights.

| Observation | Compared? |
| --- | --- |
| Results, references and cursors | Yes, whole replies |
| Page boundaries, and the number of time and ID pairs left out | Yes |
| Counts | Only the adapter's own aggregate for the tenant; the fixture offers callers no count |
| Budgets | The number, arguments and size of store reads, and the limit of 16 rows to list a page. There is no byte, cost or concurrency budget to compare |
| Watermarks, freshness | **No.** Neither the adapter contract nor the fixture has any |
| Response time, memory | **No.** The in-memory adapter scans every tenant's rows, so its time does grow with foreign writes |

## Limits

- The in-memory adapter filters by tenant in a line of Rust. It says nothing about
  Loki, ClickHouse or VictoriaTraces, their caches or their errors.
- The authority is a stand-in for the product's.
  Its lock makes every change visible at once.
- The last check and the release are two steps. A right lost between them is not
  noticed, nor can a reply be taken back.
- Foreign and made up references cost no store read, but the caller's own deleted
  record costs one. The replies are equal and the work is not. Only the caller's own
  record is concerned, but timing must be measured on the real path.
- Nothing remembers a deletion. If the very same version is written again, as a late
  replay could, the old reference resolves again; the test records this.
- A lookup covers every time but the last, `u64::MAX`, because a window leaves out its
  end. A conflicting version at that time is missed, and the record looks sound.
- To find other versions, a lookup spans nearly all of time. Real stores may refuse or
  charge for that, and one lookup per row is not a design for production.
- Pages are not a snapshot: the caller's own writes between pages can show.
- The key of the digests is a constant and issued references stay in memory without
  limit or expiry. A real key must be secret and random.

## Still required

1. Before integration: verified authorization to read telemetry in the product's own
   authority. The owner approved it for log metadata on 2026-12-30, and it is
   [implemented](otlp-intake.md#reading-log-metadata-authority-only-m3-slice-11) without a
   query. This fixture does not use it.
2. Before M3 closes: the full TEST-006 on the real, authorized query and fetch path.
   That includes these cases, and foreign, forged and missing targets compared by
   status, body, lengths and all headers but `Date`.
3. Response timing, covered and recorded separately from that comparison.
4. Counts, budgets and watermarks, once callers can see them.

G2 (engine choice, [#18](https://github.com/JNLei/observer/issues/18), with TEST-011),
TEST-038 (now a P6 exit) and G6 (before real data) stay open. So do the G3 schema and the P3
snapshot pagination and budget criteria
([#19](https://github.com/JNLei/observer/issues/19)).
