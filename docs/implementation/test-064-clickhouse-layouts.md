# TEST-064: ClickHouse physical layouts for logs and spans

Date: 2026-12-26. Status: trial results for the owner. They compare physical
layouts **inside one candidate**. They compare no engines, select nothing and
recommend no engine; ADR-020 stays proposed and G2 stays open.

Relates to: TEST-064, spec §28.3, ADR-019, ADR-020, REQ-026.

## 1. Main findings

Every answer in every measured pass matched the generator, including after
batches were written twice. Figures below are p99 after the full merge unless
said; 4M figures are medians of three, 32M figures are single runs. "Read" and
"MB read" are the query log's uncompressed bytes, not disk traffic.

**Finding a trace**

- An absent trace, or another tenant's, is cheapest with the lookup (L1, L3,
  L4): it stops at the lookup, about 1.3 to 1.8 ms at both 4M and 32M, 0.01 MB.
  Under L2 the Bloom filter's false positives are read: about 4 ms at 4M and 8.5
  to 12 ms at 32M, where on average some 22 granules pass a 1% filter for an
  absent trace (a mean over queries from all tenants, not a count for the large
  tenant alone). At 0.1% that falls to about 2.5 granules, for an index 40%
  larger.
- A present trace is the lookup's weak case. It holds only times, so the row
  query reads every service's range in them: about 35 granules at 4M and 40 at
  32M, against 6 and 24 to 25 under L2. L2 was faster at 4M (14 against 17 ms
  for logs) and slower at 32M (20.5 against 15.5 ms).

**Run ID over 7 days.** Only L2 has an index for it. At 32M it read 79 MB and
took 46 ms for logs, against 433 MB and 106 ms under L1 (spans: 69 MB and 41 ms
against 424 MB and 99 ms).

**Index size.** The lookup is by far the larger index: at 32M, L1's primary key
and lookup take about 116 MiB, against 20 MiB for L2's primary key and Bloom
filters.

**Inserts and writes**

- Bulk insert rates to the last reply are close (about 1.0 to 1.4 million
  rows/s in every layout), L2 a little ahead.
- With 20-row inserts, a layout with a lookup took about 9,500 rows/s and L2
  about 17,000, and wrote more: write amplification about 9 against 5 with the
  server's codec. Each write is two inserts, and merging the lookup's tiny parts
  rewrote about 200 MiB for 7 MiB first written (4M logs cell).
- Bulk write amplification after a full merge was 3.6 to 5.0 over the sets.
  With the codec fixed, the partitioned layouts wrote less than L1 and L2.

**L3 (daily partitions and another order)**

- "Newest 100 of a service" is 2.6 to 4.2 times slower than L1 at 4M (31 to 43
  ms against 10 to 12 ms): operation or severity comes before time, so the
  server cannot stop early.
- Logs error counts are much faster (7 against 35 ms at 4M, codec fixed),
  because severity is in the key. Spans are ordered by operation, not status,
  and gain nothing.
- With the codec fixed, run ID and, for spans, the all-service queries are
  about 1.7 to 2.3 times slower, and the spans rows table is 18% larger.
- **At 32M, after the full merge, the gaps widened.** L3 ran with a 10 GiB
  memory limit, after failing at the 4 GiB that L1 and L2 passed under. Against
  L1:
  - newest 100: about 10 times slower **only after a full merge** (154 against
    16 ms for logs, 144 against 14 ms for spans). As loaded it was about 2.8
    times slower for logs (148 against 52 ms) and 4.3 times for spans (144
    against 34 ms), and a running system does not see the fully merged state;
  - spans, all-service errors: median 260 against 55 ms (as loaded 160 against
    52), reading 700 against 151 MB. The p99, 1,142 against 69 ms (309 against
    74 as loaded), is a tail figure that is not steady: an independent review
    got 463 ms from 300 queries and 1,333 ms from a repeat of 1,000 (its runs
    are not in `test-064/`). The cause was not explained;
  - spans, p95 by operation: 281 against 69 ms; a present trace: 31 against 15
    ms; logs body substring: 155 against 78 ms;
  - run ID: 1.7 times slower for logs, 3.6 times for spans;
  - spans rows table: 22% larger (logs 3%);
  - logs error counts stayed much faster: 18 against 170 ms.

  After the full merge every 32M part was ZSTD(3), so these are not codec
  differences. As loaded, L3 still held 40% of its span bytes as LZ4.

**Daily partitions alone (L4 against L1).** With the codec fixed, size is the
same and p99 differs by at most about 6 ms. Queries bounded by time across services read
fewer rows, the one-service queries slightly more, and bulk write amplification
is lower (4.0 against 4.7 for logs, 4.0 against 5.0 for spans). The larger gap
in the main set is mostly the codec. So **at 4M rows** L3's slower queries come
from its order, not from its partitions. L4 was not run at 32M, so this is not
shown there, and partitions may add some tail latency at that size: in the
independent review's one L4 spans run at 32M (300 queries, not in `test-064/`),
p99 was 34 ms for newest 100 and 156 ms for error buckets, against L1's
published 14 and 100 ms. That is far less than L3's 144 ms for newest 100.

**The cost of collapsing copies on read** falls on queries that would otherwise
not read `payload`. At 32M under L1, logs: 24-hour error counts 170 ms and 190
MB with the collapse, 6 ms and 6 MB without; newest 100, 16 ms against 7 ms.
Spans p95 by operation: 69 ms and 107 MB against 11 ms and 10 MB. Trace reads
cost the same either way. The server keeps no batch deduplication (the P2 slice
3 finding), so this is the price of exact answers over replayed batches with
this schema. Some queries were *slower* without the collapse at 32M: run ID in
logs (L1 634 against 106 ms; L3 797 against 176 ms) and L3's logs body search
(520 against 155 ms). Why was not investigated.

**Compression is chosen by part size** (section 3). It changed rows-table size
by up to 50% and p99 by tens of per cent between layouts that differ only in
partitioning. Any later comparison should set the codec.

**Granules** are 8,192 rows at the median, as the design assumes. The large
tenant holds about 378 of them at 4M, 1,514 at 16M and 3,025 at 32M under L1
(2,950 to 3,080 over the layouts at 32M), about 3% more than rows divided by
8,192, since some granules are smaller.

## 2. What was run

| Set | Rows per signal | Codec | Layouts | Repeats |
|---|---|---|---|---|
| Main | 4M | server default | L1, L2, L3 | 3 |
| Partitions alone | 4M | server default | L4 | 1 |
| Codec fixed (added) | 4M | ZSTD(3) | L1, L2, L3, L4 | 3 |
| Large | 32M | server default | L1, L2, L3 | 1 |
| Extra point | 16M | server default | L1 | 1 |
| Kills across midnight | batches of 4,000 rows | server default | L1 (60 kills), L3 (100 kills) | 1 |

Each for logs and for spans. One layout and signal was on disk at a time, each
on a fresh server.

**Failed, and kept in the results:** both L3 cells at 32M failed on their first
attempt at the server's 4 GiB memory limit, on the "newest 100" query (logs as
loaded; spans after the full merge). L1 and L2 passed under that limit. L3 was
then run again with a 10 GiB limit; its 32M figures are from that run and are
not under the same limit as L1 and L2. The failures are listed in
`test-064/failed.txt`.

**Not run:** L4 at 32M; L2, L3 and L4 at 16M.

**About 16M:** a straight-line estimate from the 4M run put the 32M stage well
over 90 minutes, so L1 was run at 16M. Its timings showed that the estimate was
wrong (for 4 times the rows, run ID took 1.5 times as long and logs error counts
2.3 times), so 32M was run as asked. The six completed 32M cells took 76 minutes
by their phase timings; the two failed L3 attempts cost about 10 more. The 16M
cells are kept as an extra point.

## 3. Machine, version and settings

- Apple M4, 4 performance and 6 efficiency cores, 16 GB RAM, internal SSD
  (APFS), macOS 15.6 (24G84), on mains power, `caffeinate -i`. No other worker
  was running. `runs.txt` records the load average at the start of each run: for
  timed cells it was mostly 5 to 10, the experiment's own, and between 2.6 and
  14 with one exception. The midnight kill runs raised it to 28 to 48, and the
  next timed cell (logs L4, codec fixed, repeat 1) started at 42; its results
  agree with that cell's other repeats. Free disk stayed above 100 GiB.
- ClickHouse 26.12.7.8, the repository's pinned macOS arm64 binary (SHA-256
  `dc713c366a0a25bd…`), one server process on 127.0.0.1, memory limit 4 GiB,
  query log and part log on. Client and server share the machine.
- Full settings and `CREATE TABLE` statements as the server reports them:
  `test-064/settings.json`. The ones that matter:
  - Tables: `index_granularity` 8192, `index_granularity_bytes` 10 MiB,
    `fsync_after_insert`, `fsync_part_directory`, both fsync-after-merge
    settings, `non_replicated_deduplication_window = 0` (no batch
    deduplication in the store), `enable_adaptive_codec_selection` 1.
  - Inserts: `async_insert = 0`.
  - Queries: `use_query_cache`, `use_query_condition_cache` (on by default) and
    `use_uncompressed_cache` all 0; `max_threads` auto (10);
    `optimize_read_in_order` and lazy materialization on. The mark cache,
    primary index cache and the operating system's page cache stay warm.
- macOS `fsync` can leave data in the drive's cache; nothing here tests power
  loss.

**Compression depends on part size.** With no codec set, this build writes LZ4
below 100 MB and ZSTD(3) from 100 MB, judged by the size of a merge's *source*
parts (the binary's own configuration comment says so). A partitioned table has
smaller parts, so it was not compressed like an unpartitioned one: at 4M a full
merge rewrote a day's 72 MB ZSTD(3) log part as 108 MB of LZ4, and L3 and L4
logs grew by 20 to 50%. That is real behaviour of the server, but it is not a
property of the sort order. The codec-fixed set removes it.

## 4. Method

### Data

Generated from a seed (`benchmarks/storage/src/layout_data.rs`), the same for
every layout: 8 records per trace (logs and spans alike), 7 days from
2026-12-01 UTC, four tenants with 75/15/7/3% of traces, 20 services of which the
first holds 30% of records and the rest share the remainder equally, each pair
of records in a trace drawing a service (3.41 distinct services per trace on
average), 3% errors, a run ID shared by the traces of one tenant within each
block of 64. A log body is one of 1,000 marker words, 14 words from a list of
32, and a random ID. A record is on average 568 bytes of protobuf for logs and
438 for spans (740 and 632 bytes as inserted rows). Rows are loaded in time
order: no late or out-of-order data.

The rows have the trial adapter's columns: tenant, time, record ID, the promoted
fields, and the protobuf of the record as `payload`.

### Layouts

- **L1:** `ORDER BY (tenant, service, time)`, plus a table from (tenant, trace
  ID) to the trace's first and last time (`AggregatingMergeTree`). The client
  writes the lookup first, then the rows. A trace query reads the lookup, then
  the rows within those times; if the lookup has nothing, it stops.
- **L2:** the same order, no lookup, `bloom_filter(0.01) GRANULARITY 1` on trace
  ID and run ID. The trace lookups were repeated with the trace index rebuilt at
  0.001.
- **L3:** partitioned by day, `ORDER BY (tenant, service, operation, time, trace
  ID)` (logs: severity in place of operation), with L1's lookup. It also sets
  `allow_nullable_key = 1`, which no other layout does: some of its order
  columns are nullable.
- **L4:** L1 partitioned by day. L3 differed materially from L1, and L3 changes
  two things at once.

The spec and the brief do not contradict each other. §28.3 names L1, L2 and,
as worth including, daily partitions with service, span, time and trace
ordering. The brief adds a tenant prefix to L3's order, gives L3 L1's lookup
(the spec says nothing), adds L4, and takes run ID as the "selected attribute"
for L2.

### Queries

1. one service, 6 hours, newest 100;
2. one service, 24 hours, errors counted in 5-minute buckets;
3. a trace that is present (searched over all 7 days);
4. a trace that is absent;
5. another tenant's trace, which must return nothing;
6. all services, 1 hour, newest 100 errors;
7. every record of a run ID, over 7 days;
8. spans: p95 duration by operation over 1 hour; logs: newest 100 whose payload
   holds a marker word, over 1 hour (the trial schema has no body column, so
   the search is over the protobuf).

Each class had 1,000 seeded queries; tenant and service were drawn in
proportion to the rows they hold. Every query hides the copies of a replayed
batch with `LIMIT 1 BY time, record ID, payload`, as the adapter does; the same
queries without it were also timed, after the full merge.

For each class and state: all 1,000 queries were run at concurrency 4 and every
answer compared with the answer computed from the generator, which also warmed
the server; then, only if all were right, the same queries were run again,
closed loop, and timed (and checked again). Latency is measured at the client,
and includes the lookup query, the row query and decoding. Rows and bytes read
come from the query log of the timed pass (bytes are uncompressed bytes read,
not disk traffic); granules from
`EXPLAIN json = 1, indexes = 1` of the first 50 queries of the class.

A state is **as loaded** (merges quiet for 10 s, then stopped) or **after a full
merge** (`OPTIMIZE TABLE … FINAL`, then stopped). After the first repeat of each
cell, one batch in a hundred was written again and every class verified once
more over the duplicates.

### Inserts, writes and sizes

- **Bulk:** 16,384 rows per insert, 4 writers. Rows are generated up to 4M at a
  time *before* the clock starts, so the generator neither limits the rate nor
  competes for the CPU. At 16M and 32M, merges also run while the next chunk is
  generated, which flatters the time to merges finished.
- **20-row inserts:** 5,000 inserts of 20 rows, 4 writers, into empty tables:
  the first 100,000 rows of the data. Today Observer sends this size.
- Under a lookup, each insert is two: lookup, then rows. MB/s counts the rows'
  insert bytes only.
- **Write amplification:** bytes of new and merged parts (`system.part_log`,
  compressed, on disk) over bytes of new parts, both tables together; also over
  the records' protobuf bytes. The server's own log tables are not counted.
- **Index size:** primary key and skip-index bytes from `system.parts`; for the
  lookup, its whole table on disk.

## 5. Results

Medians. In the upper table of each pair, the range of the repeats is in
brackets where they differ; in the p99 table the brackets hold the as-loaded p99.
p99 is nearest rank of 1,000, so it is the eleventh-slowest query. "MB read" is
uncompressed bytes from the query log, not disk traffic. Every table,
including p50, rows read, granules, sizes as loaded, the Bloom filter at 0.1%
and the collapse cost, is in `test-064/tables.md`.

**logs, 4M rows, codec server default** (repeats: L1 3, L2 3, L3 3, L4 1)

|  | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| bulk insert, thousand rows/s to last reply | 1,155 (1,137–1,162) | 1,250 (1,130–1,251) | 1,170 (1,083–1,187) | 1,159 |
| bulk insert, MB/s to last reply | 854 (841–860) | 925 (836–926) | 866 (802–878) | 858 |
| bulk insert, thousand rows/s to merges finished | 453 (415–501) | 472 (421–507) | 803 (756–958) | 812 |
| 20-row inserts, thousand rows/s to last reply | 9.63 (9.60–9.73) | 17.6 | 9.14 (9.09–9.18) | 9.20 |
| 20-row inserts, thousand rows/s to merges finished | 8.84 (8.71–9.62) | 17.5 (17.1–17.6) | 8.98 (8.45–9.14) | 8.44 |
| write amplification, bulk, as loaded | 3.28 (3.06–3.34) | 3.10 (3.01–3.24) | 2.71 (2.68–2.71) | 2.68 |
| write amplification, bulk, after full merge | 3.94 (3.72–4.00) | 3.76 (3.67–3.90) | 3.61 (3.61–3.66) | 3.65 |
| written / raw protobuf, after full merge | 1.46 (1.38–1.48) | 1.35 (1.32–1.40) | 1.34 (1.34–1.36) | 1.35 |
| write amplification, 20-row inserts | 9.14 (9.09–9.18) | 5.21 (5.13–5.33) | 9.16 (9.12–9.42) | 9.09 |
| rows table on disk after full merge, MiB | 509 | 512 | 704 (704–776) | 756 |
| indexes after full merge (primary, skip, lookup), KiB | 21,672 | 2,561 (2,561–2,562) | 21,683 | 21,672 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| 1_service_6h_newest | 12.2 / 8.57 (12.5) | 12.2 / 8.49 (12.5) | 32.2 / 16.8 (32.1) | 9.92 / 9.68 (13.9) |
| 2_service_24h_error_buckets | 35.2 / 25.6 (37.8) | 35.3 / 25.6 (38.5) | 5.82 / 6.24 (6.90) | 19.2 / 28.1 (35.1) |
| 3_trace_present | 17.1 / 15.4 (16.7) | 14.0 / 13.1 (14.7) | 16.2 / 17.2 (17.7) | 11.6 / 14.4 (17.1) |
| 4_trace_absent | 1.43 / 0.01 (2.04) | 4.03 / 0.18 (4.80) | 1.41 / 0.01 (1.98) | 1.31 / 0.01 (1.74) |
| 5_trace_other_tenant | 1.37 / 0.01 (1.94) | 3.25 / 0.04 (4.17) | 1.45 / 0.01 (2.06) | 1.38 / 0.01 (1.80) |
| 6_all_services_1h_errors | 62.5 / 92.0 (62.4) | 59.3 / 91.8 (59.7) | 49.1 / 70.8 (50.0) | 38.4 / 84.2 (62.5) |
| 7_run_7d | 50.1 / 115 (53.6) | 43.9 / 75.3 (44.6) | 77.4 / 152 (85.6) | 36.7 / 111 (56.1) |
| 8_body_substring_1h | 51.4 / 12.5 (53.3) | 49.0 / 12.4 (49.3) | 53.2 / 13.0 (57.4) | 29.6 / 11.7 (53.3) |

**spans, 4M rows, codec server default** (repeats: L1 3, L2 3, L3 3, L4 1)

|  | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| bulk insert, thousand rows/s to last reply | 1,298 (1,275–1,313) | 1,390 (1,389–1,430) | 1,241 (1,241–1,254) | 1,288 |
| bulk insert, MB/s to last reply | 821 (806–830) | 879 (878–904) | 785 (784–793) | 815 |
| bulk insert, thousand rows/s to merges finished | 656 (630–694) | 621 (599–661) | 864 (850–983) | 983 |
| 20-row inserts, thousand rows/s to last reply | 9.59 (9.57–9.66) | 17.2 (17.1–17.2) | 9.09 (9.05–9.18) | 9.14 |
| 20-row inserts, thousand rows/s to merges finished | 9.15 (8.77–9.58) | 17.1 (17.0–17.2) | 8.72 (8.65–9.17) | 9.13 |
| write amplification, bulk, as loaded | 3.52 (3.31–3.54) | 3.48 (3.36–3.48) | 3.09 (3.07–3.12) | 2.84 |
| write amplification, bulk, after full merge | 4.18 (3.96–4.20) | 4.13 (4.01–4.13) | 4.15 (4.13–4.18) | 3.80 |
| written / raw protobuf, after full merge | 1.42 (1.34–1.42) | 1.34 (1.31–1.34) | 1.48 (1.47–1.49) | 1.29 |
| write amplification, 20-row inserts | 8.96 (8.71–9.11) | 4.93 (4.80–4.97) | 8.91 (8.84–9.11) | 8.93 |
| rows table on disk after full merge, MiB | 351 | 353 | 612 | 520 |
| indexes after full merge (primary, skip, lookup), KiB | 21,672 | 2,561 | 21,683 | 21,672 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| 1_service_6h_newest | 10.1 / 7.45 (10.3) | 10.1 / 7.44 (10.3) | 31.4 / 25.4 (31.6) | 9.03 / 8.52 (9.64) |
| 2_service_24h_error_buckets | 22.1 / 20.1 (23.7) | 22.2 / 20.1 (23.5) | 16.5 / 34.1 (16.3) | 12.5 / 22.0 (13.0) |
| 3_trace_present | 15.2 / 13.5 (14.5) | 12.2 / 11.3 (11.6) | 13.4 / 23.2 (13.8) | 10.7 / 12.6 (10.8) |
| 4_trace_absent | 1.39 / 0.01 (1.83) | 4.06 / 0.18 (4.53) | 1.42 / 0.01 (1.85) | 1.36 / 0.01 (1.79) |
| 5_trace_other_tenant | 1.34 / 0.01 (1.95) | 3.31 / 0.04 (3.82) | 1.36 / 0.01 (2.03) | 1.36 / 0.01 (1.90) |
| 6_all_services_1h_errors | 49.1 / 80.7 (42.9) | 49.1 / 80.8 (48.3) | 64.6 / 204 (61.0) | 32.6 / 74.0 (30.2) |
| 7_run_7d | 45.0 / 105 (40.1) | 38.7 / 65.5 (35.7) | 63.1 / 227 (61.3) | 33.4 / 102 (33.0) |
| 8_p95_by_operation_1h | 42.7 / 58.0 (40.2) | 41.8 / 58.1 (41.6) | 43.8 / 145 (43.1) | 28.1 / 52.5 (24.9) |

**logs, 4M rows, codec ZSTD(3)** (repeats: L1 3, L2 3, L3 3, L4 3)

|  | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| bulk insert, thousand rows/s to last reply | 977 (953–987) | 1,053 (1,002–1,073) | 990 (980–1,006) | 1,002 (984–1,020) |
| bulk insert, MB/s to last reply | 723 (706–730) | 780 (742–794) | 733 (725–744) | 741 (728–755) |
| bulk insert, thousand rows/s to merges finished | 447 (418–473) | 474 (451–757) | 714 (704–723) | 725 (693–782) |
| 20-row inserts, thousand rows/s to last reply | 9.49 (9.47–9.51) | 16.9 (16.8–17.2) | 9.02 (9.00–9.04) | 9.02 (8.94–9.09) |
| 20-row inserts, thousand rows/s to merges finished | 9.28 (8.80–9.49) | 15.3 (14.6–16.4) | 8.61 (8.45–9.01) | 8.51 (8.25–9.08) |
| write amplification, bulk, as loaded | 3.68 (3.67–3.84) | 3.62 (3.02–3.78) | 3.00 (2.92–3.09) | 2.95 (2.95–3.01) |
| write amplification, bulk, after full merge | 4.70 (4.69–4.85) | 4.64 (4.04–4.80) | 4.04 (3.96–4.12) | 3.96 (3.96–4.02) |
| written / raw protobuf, after full merge | 1.12 (1.12–1.16) | 1.07 (0.94–1.11) | 0.97 (0.95–0.99) | 0.94 (0.94–0.96) |
| write amplification, 20-row inserts | 7.57 (7.47–7.58) | 4.60 (4.59–4.62) | 7.48 (7.47–7.68) | 7.63 (7.62–7.63) |
| rows table on disk after full merge, MiB | 509 | 512 | 522 | 509 |
| indexes after full merge (primary, skip, lookup), KiB | 14,920 | 2,561 | 14,931 | 14,920 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| 1_service_6h_newest | 12.2 / 8.58 (12.9) | 12.2 / 8.56 (12.7) | 32.5 / 16.9 (32.9) | 13.7 / 9.73 (14.2) |
| 2_service_24h_error_buckets | 35.2 / 25.7 (39.4) | 35.2 / 25.7 (40.1) | 6.97 / 6.22 (8.56) | 34.9 / 28.0 (35.3) |
| 3_trace_present | 16.5 / 15.3 (17.2) | 13.6 / 13.2 (16.1) | 18.0 / 17.3 (18.2) | 16.9 / 14.3 (16.9) |
| 4_trace_absent | 1.70 / 0.01 (2.48) | 3.96 / 0.18 (5.25) | 1.65 / 0.01 (2.48) | 1.63 / 0.01 (2.55) |
| 5_trace_other_tenant | 1.69 / 0.01 (2.46) | 3.15 / 0.04 (4.38) | 1.69 / 0.01 (2.33) | 1.67 / 0.01 (2.48) |
| 6_all_services_1h_errors | 57.0 / 92.3 (64.4) | 58.0 / 92.3 (65.9) | 54.0 / 71.7 (52.1) | 61.2 / 84.4 (60.1) |
| 7_run_7d | 50.3 / 115 (61.8) | 43.4 / 75.1 (55.6) | 86.1 / 153 (85.1) | 56.7 / 111 (56.0) |
| 8_body_substring_1h | 47.1 / 12.5 (56.6) | 48.4 / 12.5 (59.4) | 59.5 / 12.9 (57.9) | 52.4 / 11.7 (52.3) |

**spans, 4M rows, codec ZSTD(3)** (repeats: L1 3, L2 3, L3 3, L4 3)

|  | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| bulk insert, thousand rows/s to last reply | 1,119 (1,116–1,123) | 1,216 (1,213–1,236) | 1,082 (1,076–1,095) | 1,133 (1,128–1,137) |
| bulk insert, MB/s to last reply | 708 (705–710) | 769 (767–781) | 684 (680–692) | 716 (713–719) |
| bulk insert, thousand rows/s to merges finished | 531 (526–566) | 538 (485–561) | 781 (743–907) | 843 (776–843) |
| 20-row inserts, thousand rows/s to last reply | 9.45 (9.38–9.50) | 16.8 (16.6–16.8) | 9.00 (8.93–9.04) | 8.99 (8.91–9.01) |
| 20-row inserts, thousand rows/s to merges finished | 8.64 (8.48–8.87) | 15.1 (15.0–15.4) | 8.19 (8.12–9.04) | 8.57 (8.45–9.01) |
| write amplification, bulk, as loaded | 4.01 (3.72–4.03) | 3.95 (3.80–4.02) | 3.20 (3.18–3.23) | 3.01 (2.97–3.07) |
| write amplification, bulk, after full merge | 5.03 (4.74–5.05) | 4.98 (4.83–5.05) | 4.35 (4.34–4.38) | 4.04 (3.99–4.09) |
| written / raw protobuf, after full merge | 1.08 (1.01–1.08) | 1.02 (0.99–1.04) | 0.97 (0.96–0.97) | 0.86 (0.85–0.87) |
| write amplification, 20-row inserts | 7.10 (6.95–7.16) | 4.17 (4.12–4.29) | 7.22 (7.14–7.32) | 7.32 (7.29–7.36) |
| rows table on disk after full merge, MiB | 351 | 353 | 413 | 350 |
| indexes after full merge (primary, skip, lookup), KiB | 14,920 | 2,561 (2,561–2,562) | 14,931 | 14,920 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 | L2 | L3 | L4 |
|---|---|---|---|---|
| 1_service_6h_newest | 10.1 / 7.48 (10.4) | 10.1 / 7.46 (10.3) | 42.5 / 25.4 (42.4) | 11.6 / 8.51 (12.3) |
| 2_service_24h_error_buckets | 22.1 / 20.1 (23.9) | 22.1 / 20.1 (23.7) | 28.3 / 34.1 (27.9) | 21.8 / 22.0 (22.3) |
| 3_trace_present | 15.5 / 13.7 (14.7) | 12.1 / 11.5 (12.3) | 19.2 / 23.2 (19.3) | 14.4 / 12.5 (14.7) |
| 4_trace_absent | 1.65 / 0.01 (2.48) | 4.15 / 0.18 (4.65) | 1.66 / 0.01 (2.72) | 1.67 / 0.01 (2.73) |
| 5_trace_other_tenant | 1.69 / 0.01 (2.36) | 3.37 / 0.04 (3.64) | 1.68 / 0.01 (2.79) | 1.68 / 0.01 (2.62) |
| 6_all_services_1h_errors | 48.5 / 80.5 (49.7) | 47.8 / 80.8 (51.4) | 102 / 204 (90.7) | 48.9 / 73.9 (48.3) |
| 7_run_7d | 44.0 / 105 (44.3) | 37.5 / 65.7 (38.4) | 101 / 227 (98.8) | 46.8 / 102 (48.2) |
| 8_p95_by_operation_1h | 44.9 / 58.0 (41.6) | 46.3 / 58.2 (46.3) | 79.8 / 144 (74.8) | 43.2 / 52.5 (41.3) |

**logs, 16M rows, codec server default** (repeats: L1 1)

|  | L1 |
|---|---|
| bulk insert, thousand rows/s to last reply | 1,018 |
| bulk insert, MB/s to last reply | 757 |
| bulk insert, thousand rows/s to merges finished | 736 |
| 20-row inserts, thousand rows/s to last reply | 9.59 |
| 20-row inserts, thousand rows/s to merges finished | 9.38 |
| write amplification, bulk, as loaded | 3.31 |
| write amplification, bulk, after full merge | 3.97 |
| written / raw protobuf, after full merge | 1.46 |
| write amplification, 20-row inserts | 9.07 |
| rows table on disk after full merge, MiB | 2,030 |
| indexes after full merge (primary, skip, lookup), KiB | 85,636 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 |
|---|---|
| 1_service_6h_newest | 13.1 / 14.4 (22.8) |
| 2_service_24h_error_buckets | 82.2 / 97.8 (88.7) |
| 3_trace_present | 15.7 / 15.6 (16.7) |
| 4_trace_absent | 1.45 / 0.01 (2.22) |
| 5_trace_other_tenant | 1.53 / 0.01 (2.09) |
| 6_all_services_1h_errors | 63.6 / 129 (69.7) |
| 7_run_7d | 73.5 / 253 (72.9) |
| 8_body_substring_1h | 56.4 / 26.5 (60.3) |

**spans, 16M rows, codec server default** (repeats: L1 1)

|  | L1 |
|---|---|
| bulk insert, thousand rows/s to last reply | 1,191 |
| bulk insert, MB/s to last reply | 757 |
| bulk insert, thousand rows/s to merges finished | 981 |
| 20-row inserts, thousand rows/s to last reply | 9.55 |
| 20-row inserts, thousand rows/s to merges finished | 9.55 |
| write amplification, bulk, as loaded | 3.48 |
| write amplification, bulk, after full merge | 4.13 |
| written / raw protobuf, after full merge | 1.39 |
| write amplification, 20-row inserts | 8.65 |
| rows table on disk after full merge, MiB | 1,391 |
| indexes after full merge (primary, skip, lookup), KiB | 85,636 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 |
|---|---|
| 1_service_6h_newest | 11.1 / 12.6 (21.5) |
| 2_service_24h_error_buckets | 46.0 / 76.8 (48.8) |
| 3_trace_present | 13.2 / 14.0 (14.9) |
| 4_trace_absent | 1.44 / 0.01 (2.36) |
| 5_trace_other_tenant | 1.45 / 0.01 (2.14) |
| 6_all_services_1h_errors | 52.4 / 113 (56.8) |
| 7_run_7d | 67.4 / 244 (63.5) |
| 8_p95_by_operation_1h | 40.9 / 78.2 (43.4) |

**logs, 32M rows, codec server default** (repeats: L1 1, L2 1, L3 1)

L3 ran with a server memory limit of 10 GiB, the others with 4 GiB.

|  | L1 | L2 | L3 |
|---|---|---|---|
| bulk insert, thousand rows/s to last reply | 1,031 | 1,140 | 1,099 |
| bulk insert, MB/s to last reply | 768 | 849 | 819 |
| bulk insert, thousand rows/s to merges finished | 674 | 683 | 926 |
| 20-row inserts, thousand rows/s to last reply | 9.68 | 17.5 | 9.10 |
| 20-row inserts, thousand rows/s to merges finished | 8.76 | 17.5 | 9.09 |
| write amplification, bulk, as loaded | 3.65 | 3.62 | 3.21 |
| write amplification, bulk, after full merge | 4.30 | 4.28 | 3.88 |
| written / raw protobuf, after full merge | 1.58 | 1.53 | 1.44 |
| write amplification, 20-row inserts | 8.89 | 5.14 | 9.16 |
| rows table on disk after full merge, MiB | 4,053 | 4,073 | 4,179 |
| indexes after full merge (primary, skip, lookup), KiB | 118,730 | 20,541 | 118,816 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 | L2 | L3 |
|---|---|---|---|
| 1_service_6h_newest | 16.3 / 15.0 (52.5) | 16.5 / 15.0 (45.0) | 154 / 73.9 (148) |
| 2_service_24h_error_buckets | 170 / 190 (169) | 168 / 191 (174) | 18.0 / 12.5 (20.6) |
| 3_trace_present | 15.5 / 15.6 (16.5) | 20.5 / 14.4 (21.6) | 20.6 / 20.8 (20.7) |
| 4_trace_absent | 1.76 / 0.01 (2.35) | 11.8 / 1.44 (13.3) | 1.74 / 0.01 (2.28) |
| 5_trace_other_tenant | 1.68 / 0.01 (2.15) | 8.54 / 0.32 (9.79) | 1.67 / 0.01 (2.07) |
| 6_all_services_1h_errors | 81.2 / 174 (96.7) | 81.4 / 173 (98.0) | 77.2 / 90.9 (70.5) |
| 7_run_7d | 106 / 433 (115) | 46.2 / 79.1 (56.3) | 176 / 507 (204) |
| 8_body_substring_1h | 78.4 / 40.8 (80.7) | 81.2 / 40.9 (77.8) | 155 / 51.3 (135) |

**spans, 32M rows, codec server default** (repeats: L1 1, L2 1, L3 1)

L3 ran with a server memory limit of 10 GiB, the others with 4 GiB.

|  | L1 | L2 | L3 |
|---|---|---|---|
| bulk insert, thousand rows/s to last reply | 1,230 | 1,373 | 1,251 |
| bulk insert, MB/s to last reply | 784 | 874 | 797 |
| bulk insert, thousand rows/s to merges finished | 981 | 986 | 1,126 |
| 20-row inserts, thousand rows/s to last reply | 9.54 | 17.1 | 9.09 |
| 20-row inserts, thousand rows/s to merges finished | 9.40 | 17.1 | 9.08 |
| write amplification, bulk, as loaded | 3.93 | 3.84 | 3.57 |
| write amplification, bulk, after full merge | 4.57 | 4.48 | 4.31 |
| written / raw protobuf, after full merge | 1.53 | 1.44 | 1.52 |
| write amplification, 20-row inserts | 8.59 | 4.84 | 8.91 |
| rows table on disk after full merge, MiB | 2,773 | 2,793 | 3,382 |
| indexes after full merge (primary, skip, lookup), KiB | 118,730 | 20,541 | 118,815 |

p99 ms / MB read per query, after full merge (p99 as loaded in brackets):

| query | L1 | L2 | L3 |
|---|---|---|---|
| 1_service_6h_newest | 13.7 / 13.1 (33.8) | 11.5 / 13.1 (33.8) | 144 / 91.0 (144) |
| 2_service_24h_error_buckets | 99.9 / 149 (106) | 101 / 150 (104) | 126 / 183 (117) |
| 3_trace_present | 14.7 / 13.9 (14.5) | 19.1 / 12.9 (20.6) | 31.4 / 38.5 (25.0) |
| 4_trace_absent | 1.74 / 0.01 (2.31) | 12.1 / 1.42 (13.9) | 1.54 / 0.01 (2.80) |
| 5_trace_other_tenant | 1.75 / 0.01 (2.00) | 8.97 / 0.31 (9.98) | 1.76 / 0.01 (2.72) |
| 6_all_services_1h_errors | 69.4 / 151 (73.7) | 69.0 / 151 (75.8) | 1,142 / 700 (309) |
| 7_run_7d | 98.8 / 424 (102) | 40.6 / 69.2 (42.8) | 360 / 790 (332) |
| 8_p95_by_operation_1h | 68.7 / 107 (70.3) | 69.5 / 107 (68.2) | 281 / 499 (200) |

## 6. Kills while batches crossed midnight

Batches of 4,000 rows, 2,000 each side of midnight, 4 writers; the server got
SIGKILL 5 to 155 ms after they started, was restarted, and every
unacknowledged batch was written again.

| signal | layout | kills | acknowledged | not acknowledged | of those: nothing stored | both days | one day only | other | acknowledged not whole | not exact after retry | rows outside lookup |
|---|---|---|---|---|---|---|---|---|---|---|---|
| logs | L1 | 60 | 1377 | 199 | 182 | 17 | 0 | 0 | 0 | 0 | 0 |
| logs | L3 | 100 | 1701 | 383 | 340 | 36 | 7 | 0 | 0 | 0 | 0 |
| spans | L1 | 60 | 1451 | 174 | 163 | 11 | 0 | 0 | 0 | 0 | 0 |
| spans | L3 | 100 | 1770 | 390 | 332 | 48 | 10 | 0 | 0 | 0 | 0 |

- Every acknowledged batch was whole. After the retry, every batch was exact
  once copies were collapsed, and no stored row lay outside its lookup entry.
- **A batch that crosses midnight is not atomic under daily partitions:** some
  unacknowledged batches left one day's rows stored and not the other's. They
  are visible to queries until the retry, and stay half-stored if nobody
  retries. Under L1 none did: one insert is one part.
- Writing the lookup first leaves entries with no rows after a kill. They cost
  a wasted row query and lose nothing.

## 7. Added to `scripts/bench-storage.sh`

- The shared suite and its negative controls now also run on ClickHouse seen as
  a spans-only adapter, so the core checks run on spans and not only on logs.
- A new proof, `crash_retry_two_days`, kills the server while batches holding
  one row in each of two days are in flight. It runs on the adapter's
  unpartitioned table.

Run of `scripts/bench-storage.sh` on 2026-12-26 at commit `f064fbc` (exit 0):

- Loki: accepted, every check passed, 9 of 9 controls caught.
- ClickHouse: 17 checks passed and durability UNVERIFIED (as before), 12 of 12
  controls caught; the same counts seen as spans only; 9 of 9 proofs passed.
  `crash_retry_two_days`: 60 kills, 670 unacknowledged inserts written again,
  no batch other than whole.
- VictoriaTraces: accepted, 18 checks passed, 10 of 10 controls caught, 7 of 7
  proofs passed.

`cargo test --release` for `storage-bench` and `p1-bench`,
`cargo fmt --all -- --check`, clippy with `-D warnings` on both and
`scripts/check.sh` all exited 0.

## 8. Limitations and what was not tested

- One machine, one server, no replication; the client competes with the server.
- Closed loop at concurrency 4: these are service times, not latency at an
  arrival rate. Warm only; **cold reads were not measured**.
- No inserts ran while queries were timed. Mixed load is TEST-067's.
- No late or out-of-order data, backfill, deletion, TTL or retention. All of
  these bear on partitions and on time-ordered merges.
- Synthetic data: compression ratios, and so bytes read and written, depend on
  it. The trace and span IDs are random; the text is drawn from 32 words.
- One repeat at 16M and 32M, and for L4 in the main set. p99 from 1,000 queries
  moves by several milliseconds between repeats.
- L3 at 32M ran under a 10 GiB server limit and L1 and L2 under 4 GiB, on a 16 GB
  machine. How much memory each layout needs at least was not measured, and no
  query setting that might have let L3 pass at 4 GiB was tried.
- The state "as loaded" depends on when the server chose to merge; part counts
  varied between repeats.
- The fully merged state is not what a running system sees.
- L1's lookup holds only times. Adding the service, which would narrow the row
  query of a present trace, was not tried.
- Bloom filters were tried only at granularity 1, on trace and run IDs.
  Attribute filters were not tried.
- The 20-row inserts are 100,000 rows; a long run of them was not tried.

## 9. Reproducing

```sh
O=benchmarks/ingest/results/layout          # ignored by git
scripts/bench-layout.sh cells $O 4000000 0 l1 l2 l3 l4
scripts/bench-layout.sh cells $O 4000000 1 l3 l2 l1
scripts/bench-layout.sh cells $O 4000000 2 l2 l1 l3
CODEC='ZSTD(3)' scripts/bench-layout.sh cells $O 4000000 0 l1 l2 l3 l4   # and repeats 1, 2
scripts/bench-layout.sh cells $O 32000000 0 l1 l2 l3
MEMORY=10737418240 scripts/bench-layout.sh cells $O 32000000 0 l3
scripts/bench-layout.sh midnight $O
python3 benchmarks/storage/layout_report.py collect $O docs/implementation/test-064
python3 benchmarks/storage/layout_report.py summary docs/implementation/test-064
```

`test-064/` holds `results.jsonl` (one line per cell), `midnight.jsonl`,
`settings.json`, `tables.md`, `machine.txt`, `runs.txt` (start time, load and
free disk of every run) and `failed.txt`. Raw run files and server data are not
in git. The data and the queries follow from seed 42.
