"""P1 S7b scenario evidence oracle: a pure function over plain rows. No I/O.

`judge(evidence, expect)` returns `pass`, `fail` (named VIOLATIONS) or
`invalid` (named INVALID reasons: the evidence cannot support a verdict).
`invalid` wins over `fail`, and both lists are always returned.

Evidence (the caller loads it; `tenant` is a name, `signal` is logs or traces):

- `ledger`: the lines of every generator run that sent to these tenants.
- `arrivals`, `deliveries`, `rejections`, `attempts`: the sink's rows.
  `attempts` is needed unless `expect["registry"]` is false.
- `arrival_status`: the reply to `arrivals`. `sink_log`: every sink process's
  output, with one `SINK_READY ... arrivals=on` line per process.
- `routes`: `routes` replies, summed by the caller across removals and restarts.
- `log`: rows still in the Observer ingest log, as `tenant, signal, batch` (hex),
  `tenant_seq, n, outcome, outcome_ns, auth_hold, auth_hold_ns, delivery_flags,
  rejected_count`. The logs must be new for the trial.
- `reconcile`: the verdict of the unchanged reconciler, with all four fidelity
  lists.
- `clock`: `[[wall_ns, monotonic_ns] at start, [..] at end]`.
- Optional: `samples` (status: `tenant, signal, start_ns, end_ns,
  reported_tenant, committed, indexed, completeness, faulted`, checked against
  `tenant_ids`; when given, every tenant and signal whose order is known needs
  one), `attempt_samples` (`t_ns, attempts`) and `consumer` (`ambiguous`, summed
  over both signals).

Every delivery must belong to exactly one arrival, by batch and `received_ns`.
With the registry, a committed attempt's arrival owns one delivery per record
it did not reject, and any other arrival owns none.

Expect: `classes` (required: exact count per class, over acknowledged record
copies), `route_hits` (`{route id: hits}`; None means at least one, for a fault
that is retried an unknown number of times), `intake_refusals` (default false:
every intake 429 and 503 of this trial is declared to have committed nothing, so
acknowledged order stays known; a commit behind one is then a violation),
`lost_replies` (required once a
reply was to be dropped or hung), `accounting` (legacy or probe; probe needs
the registry), `max_copies` (per batch and sequence, default 1), `drained`
(default true), `registry` (default true), `hold_ns` (when a held batch's
credential was revoked, default 0), `sink_starts` (sink processes, default 1)
and `requires` (optional evidence keys that must be present and not empty). Any
other key or value is rejected.
An outage, kill or revocation is a fault of the scenario that this function
cannot see; the scenario must show that it happened.

What this cannot establish, and does not claim:

- That a reply reached the client. `replied_ns` is taken before the reply is
  handed to the HTTP server; only its absence on a route's dropped reply is used.
- Which of two identical copies a rejection row names: it holds only tenant,
  signal and sequence. Only a retained partial row ties it to a batch.
- Anything about a request the sink refused before writing an arrival row, or
  about a sender whose ledger is not given.
- That a 503 from intake committed nothing; only a 429 is read as a refusal,
  unless `intake_refusals` declares it.
- A batch's `tenant_seq` unless its tenant and signal were sent to one request at
  a time with every outcome known.
- Which of two identical copies an accepted, deleted row was. A sample that
  could mean either is rejected.
- Without the registry: how many records an arrival should have stored, or that
  a routed refusal was answered.
- That a supplied `sink_log` is complete beyond its `SINK_READY` lines.
- Anything between two samples, or about an attempt no sample saw.
- Historical duplicate flags: an accepted row and its flags are deleted.
"""

from collections import Counter, defaultdict

VIOLATIONS = (
    "a3_transform_mismatch", "acked_missing", "capacity_not_returned",
    "class_count_mismatch", "committed_out_of_bounds", "completeness_false",
    "concurrent_attempt", "corrupt", "foreign_run", "genuine_copy_lost",
    "held_delivered", "index_overclaim", "not_drained", "position_regressed",
    "record_id_collision", "record_id_unstable", "refused_present",
    "released_before_evidence", "replay_excess", "resent_after_commit",
    "stranded", "tenant_mismatch", "unflagged_ambiguity",
)

INVALID = (
    "ambiguous_attribution", "ambiguous_rejection", "arrival_write_failed",
    "attempt_still_open", "attempt_without_arrival", "bad_expectation",
    "clock_step", "evidence_missing",
    "fault_not_observed", "incoherent_delivery", "intake_partial",
    "lost_reply_disagreement",
    "nothing_exercised", "route_overflow", "sink_commit_failed", "sink_fault",
    "timing_ambiguous", "unattributed_arrival", "unattributed_delivery",
    "unclassified_row", "unmapped_row", "unresolved_ledger",
)

CLASSES = ("stored", "sink_rejected", "quarantined", "held", "open", "missing")

REQUIRED = (
    "ledger", "arrivals", "arrival_status", "sink_log", "deliveries",
    "rejections", "log", "reconcile", "clock",
)

EXPECT_KEYS = (
    "accounting", "classes", "drained", "hold_ns", "intake_refusals",
    "lost_replies", "max_copies", "registry", "requires", "route_hits",
    "sink_starts",
)

# Arrival modes that answer an error of their own, or that lose the reply.
REFUSING = ("503", "400", "429")
LOSING = ("commit_then_drop_reply", "hang")

# What the sink prints when its own evidence or storage failed.
SINK_LOG_MARKERS = (
    ("sink arrival write failed", "arrival_write_failed"),
    ("sink commit failed", "sink_commit_failed"),
    ("sink replied-mark failed", "sink_fault"),
    ("sink attempt not registered", "sink_fault"),
    ("sink attempt end not recorded", "sink_fault"),
    ("sink route tracking overflowed", "route_overflow"),
)

FIDELITY = ("corrupt", "foreign_run", "stranded", "a3_transform_mismatch")
# Ingest log outcomes: 1 accepted, 2 partial, 3 rejected, 4 corrupt, 5 retry
# exhausted.
ACCEPTED = 1
PARTIAL = 2
QUARANTINE = (3, 4, 5)
POSSIBLY_IN_SINK = 1 << 1
MAX_CLOCK_DRIFT_NS = 50_000_000


class _Findings:
    def __init__(self):
        self.violations = defaultdict(list)
        self.invalid = defaultdict(list)

    def violation(self, name, detail):
        assert name in VIOLATIONS, name
        self.violations[name].append(detail)

    def void(self, name, detail):
        assert name in INVALID, name
        self.invalid[name].append(detail)

    def result(self, classes=None, copies=None):
        status = "invalid" if self.invalid else "fail" if self.violations else "pass"
        return {
            "status": status,
            "violations": sorted(self.violations),
            "invalid": sorted(self.invalid),
            "detail": {k: v[:5] for k, v in
                       list(self.violations.items()) + list(self.invalid.items())},
            "classes": classes or {},
            # Physical deliveries per batch.
            "copies": copies or {},
        }


def _seqs(first, last):
    return range(first, last + 1)


def _check_expect(expect, found):
    """Reject what is undeclared or unknown. False when a value is unusable."""
    def count(value, least=0):
        return type(value) is int and value >= least

    def counts(value):
        return isinstance(value, dict) and all(map(count, value.values()))

    valid = {
        "accounting": lambda v: v in ("legacy", "probe"),
        "classes": lambda v: counts(v) and set(v) <= set(CLASSES),
        "drained": lambda v: type(v) is bool,
        "hold_ns": count,
        "intake_refusals": lambda v: type(v) is bool,
        "lost_replies": lambda v: v is None or count(v),
        "max_copies": lambda v: count(v, 1),
        "registry": lambda v: type(v) is bool,
        "requires": lambda v: isinstance(v, (list, tuple))
        and all(isinstance(k, str) for k in v),
        "route_hits": lambda v: isinstance(v, dict)
        and all(n is None or count(n) for n in v.values()),
        "sink_starts": lambda v: count(v, 1),
    }
    for key in sorted(set(expect) - set(EXPECT_KEYS)):
        found.void("bad_expectation", "unknown key %s" % key)
    bad = [k for k in EXPECT_KEYS if k in expect and not valid[k](expect[k])]
    for key in bad:
        found.void("bad_expectation", "bad value of %s" % key)
    if "classes" not in expect:
        found.void("bad_expectation", "classes not declared")
    # The probe checks read attempt rows, so without them none could fire.
    if expect.get("accounting") == "probe" and expect.get("registry") is False:
        found.void("bad_expectation", "probe accounting needs the registry")
    return not bad


def _record_id_batch(record_id):
    batch, _, ordinal = (record_id or "").partition("-")
    hexed = len(batch) == 32 and all(c in "0123456789abcdef" for c in batch)
    return batch if hexed and ordinal.isdigit() else None


def _sends(ledger, found):
    """One entry per request a generator made, from its paired ledger lines."""
    intents, results, sends = Counter(), Counter(), []
    for line in ledger:
        key = tuple(line.get(k) for k in
                    ("run", "tenant", "signal", "first_seq", "last_seq", "copy"))
        if line.get("kind") == "intent":
            intents[key] += 1
        elif line.get("kind") == "result":
            results[key] += 1
            sends.append(line)
        else:
            found.void("unresolved_ledger", "unknown line kind")
    if intents != results:
        found.void("unresolved_ledger", "intents and results do not pair")
    for send in sends:
        if send["http_status"] == 200 and send.get("rejected"):
            found.void("intake_partial", "intake did not say which records it rejected")
    if not any(s["http_status"] == 200 for s in sends):
        found.void("nothing_exercised", "no acknowledged request")
    return sends


def _acked_in_order(sends, refusals=False):
    """`(tenant, signal)` to its acknowledged sends in `tenant_seq` order, for
    each pair sent one request at a time with every outcome known."""
    grouped = defaultdict(list)
    for send in sends:
        grouped[send["tenant"], send["signal"]].append(send)
    ordered = {}
    for pair, group in grouped.items():
        group = sorted(group, key=lambda s: s["sent_ns"])
        known = all(
            s["http_status"] in (429, 503) if refusals and _refusal(s)
            else s["http_status"] != 429 and
            (s["http_status"] == 200 or 400 <= s["http_status"] < 500)
            for s in group)
        serial = all(a["reply_ns"] is not None and a["reply_ns"] <= b["sent_ns"]
                     for a, b in zip(group, group[1:]))
        if known and serial:
            ordered[pair] = [s for s in group if s["http_status"] == 200]
    return ordered


def _refusal(send):
    return send["http_status"] in (429, 503)


def _batches(arrivals, found):
    """Batch ID to `(tenant, signal, first, last)`, from arrival rows."""
    shapes, seen_attempts = {}, set()
    for row in arrivals:
        attempt = row["attempt"]
        if attempt is not None:
            if attempt in seen_attempts:
                found.void("ambiguous_attribution", "two arrivals for one attempt")
            seen_attempts.add(attempt)
        if not row["batch"] or not row["tenant"]:
            found.void("unattributed_arrival", "arrival %s" % row["id"])
            continue
        shape = (row["tenant"], row["signal"], row["first_seq"], row["last_seq"])
        known = shapes.setdefault(row["batch"], shape)
        if known != shape or row["records"] != row["last_seq"] - row["first_seq"] + 1:
            found.void("ambiguous_attribution", "batch %s" % row["batch"])
    return shapes


def _retained(log, shapes, ordered, found):
    """Batch ID to its ingest log row. A batch that never arrived takes its
    sequences from `tenant_seq` order, which is added to `shapes`."""
    rows, positions = {}, set()
    for row in log:
        batch, pair = row["batch"], (row["tenant"], row["signal"])
        if batch in rows:
            found.void("ambiguous_attribution", "two log rows for batch %s" % batch)
            continue
        position = pair + (row["tenant_seq"],)
        if position in positions:
            found.void("ambiguous_attribution", "two log rows at %s/%s/%s" % position)
        positions.add(position)
        mapped = None
        acked = ordered.get(pair)
        if acked is not None:
            if 1 <= row["tenant_seq"] <= len(acked):
                send = acked[row["tenant_seq"] - 1]
                mapped = pair + (send["first_seq"], send["last_seq"])
            else:
                found.void("ambiguous_attribution", "tenant_seq of batch %s" % batch)
        shape = shapes.get(batch)
        if shape is None:
            if mapped is None:
                found.void("unmapped_row", "batch %s never arrived" % batch)
                continue
            shape = shapes[batch] = mapped
        elif mapped is not None and mapped != shape:
            found.void("ambiguous_attribution", "tenant_seq of batch %s" % batch)
        if shape[:2] != pair or row["n"] != shape[3] - shape[2] + 1:
            found.void("ambiguous_attribution", "log row of batch %s" % batch)
            continue
        rows[batch] = row
    return rows


def _owners(arrivals, found):
    """`(batch, received_ns)` to its arrival's index: the sink writes both into
    every delivery of a request. Also the indexes that share a key."""
    owners, shared, ids = {}, set(), set()
    for index, row in enumerate(arrivals):
        if row["id"] in ids:
            found.void("ambiguous_attribution", "two arrivals numbered %s" % row["id"])
        ids.add(row["id"])
        if not row["batch"]:
            continue
        key = (row["batch"], row["received_ns"])
        if key in owners:
            found.void("ambiguous_attribution", "two arrivals of %s at %s" % key)
            shared |= {owners[key], index}
        owners[key] = index
    return owners, shared


def _delivered(deliveries, shapes, arrived, found):
    """`(batch, seq)` to its physical deliveries, and each arrival's index to
    the deliveries it owns."""
    delivered, owners = defaultdict(list), {}
    owned = defaultdict(list)
    for row in deliveries:
        record = (row["tenant"], row["signal"], row["seq"])
        batch = _record_id_batch(row["record_id"])
        shape = shapes.get(batch)
        if (shape is None or shape[:2] != record[:2]
                or not shape[2] <= row["seq"] <= shape[3]):
            found.void("unattributed_delivery", "%s/%s/%s" % record)
            continue
        if owners.setdefault(row["record_id"], record) != record:
            found.violation("record_id_collision", row["record_id"])
        delivered[batch, row["seq"]].append(row)
        index = arrived.get((batch, row["received_ns"]))
        if index is None:
            found.void("unattributed_delivery",
                       "no arrival of %s at %s" % (batch, row["received_ns"]))
        else:
            owned[index].append(row)
    for (batch, seq), copies in delivered.items():
        if len({c["record_id"] for c in copies}) > 1:
            found.violation("record_id_unstable", "batch %s seq %s" % (batch, seq))
    return delivered, owned


def _check_owned(arrivals, owned, shared, attempts, rejections, lost, registry,
                 found):
    """Hold each arrival's deliveries to what its attempt says it did, and each
    planned refusal or rejection to having happened."""
    rejected = {(r["tenant"], r["signal"], r["seq"]) for r in rejections}
    for index, row in enumerate(arrivals):
        if (not row["batch"] or index in shared
                or row["records"] != row["last_seq"] - row["first_seq"] + 1):
            continue
        pair = (row["tenant"], row["signal"])
        got = owned.get(index, [])
        seqs = {d["seq"] for d in got}
        where = "arrival %s" % row["id"]
        if len(seqs) != len(got):
            found.void("incoherent_delivery", "%s stored a sequence twice" % where)
        refusing = row["mode"] in REFUSING
        rejecting = row["route"] is not None and row["mode"].startswith("partial")
        expected = 0 if refusing else None
        if registry:
            attempt = attempts.get(row["attempt"])
            if attempt is None or attempt["state"] == "open":
                continue
            committed = attempt["state"] == "committed"
            expected = row["records"] - attempt["rejected"] if committed else 0
            if refusing and not (attempt["state"] == "refused"
                                 and attempt["http_status"] == int(row["mode"])):
                found.void("fault_not_observed",
                           "%s was not refused with %s" % (where, row["mode"]))
            if rejecting and not (committed and attempt["rejected"]):
                found.void("fault_not_observed", "%s rejected nothing" % where)
        elif rejecting and len(seqs) == row["records"]:
            found.void("fault_not_observed", "%s rejected nothing" % where)
        if expected is None or len(got) == expected:
            continue
        # Fewer deliveries are explained only by records already reported lost.
        absent = [pair + (seq,) for seq in _seqs(row["first_seq"], row["last_seq"])
                  if seq not in seqs and pair + (seq,) not in rejected]
        if len(got) > expected or not absent or any(r not in lost for r in absent):
            found.void("incoherent_delivery",
                       "%s owns %s deliveries, not %s" % (where, len(got), expected))


def _class_of(batch, seq, shape, delivered, row, rejected, found):
    if (batch, seq) in delivered:
        return "stored"
    if row is None:
        return "missing"
    if row["outcome"] == PARTIAL:
        seqs = {s for s in _seqs(shape[2], shape[3]) if shape[:2] + (s,) in rejected}
        if seq in seqs and len(seqs) == row["rejected_count"]:
            return "sink_rejected"
    if row["outcome"] in QUARANTINE:
        return "quarantined"
    if row["outcome"] is None:
        return "held" if row["auth_hold"] else "open"
    # A hold does not excuse an outcome that says the record was dealt with.
    if row["outcome"] == PARTIAL or (row["outcome"] == ACCEPTED and row["auth_hold"]):
        return "missing"
    found.void("unclassified_row", "batch %s outcome %s" % (batch, row["outcome"]))
    return "missing"


def _check_copies(sends, shapes, delivered, rows, rejections, expect, found):
    """Give each acknowledged copy of each record exactly one class. Returns
    the counts and the records that lost a copy."""
    acked, ambiguous, refused = Counter(), Counter(), Counter()
    for send in sends:
        status = send["http_status"]
        for seq in _seqs(send["first_seq"], send["last_seq"]):
            record = (send["tenant"], send["signal"], seq)
            if status == 200:
                acked[record] += 1
            elif status == 429 or (expect.get("intake_refusals") and status == 503):
                refused[record] += 1
            elif not 400 <= status < 500:
                ambiguous[record] += 1
    covering = defaultdict(list)
    for batch, shape in sorted(shapes.items()):
        for seq in _seqs(shape[2], shape[3]):
            covering[shape[:2] + (seq,)].append(batch)
    rejected = {(r["tenant"], r["signal"], r["seq"]) for r in rejections}
    for record in rejected:
        batches = covering.get(record, [])
        if not batches:
            found.void("unattributed_delivery", "rejection %s/%s/%s" % record)
        partial = [b for b in batches
                   if rows.get(b) is not None and rows[b]["outcome"] == PARTIAL]
        if len(partial) > 1:
            found.void("ambiguous_rejection", "%s/%s/%s" % record)

    classes = Counter({name: 0 for name in CLASSES})
    lost = set()
    for record in sorted(set(acked) | set(covering)):
        batches = covering.get(record, [])
        wanted = acked[record]
        if len(batches) > wanted + ambiguous[record]:
            if refused[record]:
                found.violation("refused_present", "%s/%s/%s" % record)
            elif wanted:
                found.violation("record_id_unstable", "%s/%s/%s" % record)
            else:
                found.void("unattributed_delivery",
                           "no request explains %s/%s/%s" % record)
        got = [_class_of(b, record[2], shapes[b], delivered, rows.get(b), rejected, found)
               for b in batches]
        present = [c for c in got if c != "missing"]
        if len(present) < wanted:
            name = "genuine_copy_lost" if present else "acked_missing"
            found.violation(name, "%s/%s/%s" % record)
            lost.add(record)
            present += ["missing"] * (wanted - len(present))
        elif len(present) > wanted:
            if wanted and len(set(present)) > 1:
                found.void("ambiguous_attribution",
                           "which copy of %s/%s/%s was acknowledged" % record)
            present = present[:wanted]
        classes.update(present)

    for (batch, seq), copies in delivered.items():
        if len(copies) > expect.get("max_copies", 1):
            found.violation("replay_excess", "batch %s seq %s" % (batch, seq))
    return dict(classes), lost


def _check_rows(arrivals, delivered, rows, expect, found):
    with_delivery = {batch for batch, _ in delivered}
    for batch, row in rows.items():
        if (row["outcome"] in QUARANTINE and batch in with_delivery
                and not row["delivery_flags"] & POSSIBLY_IN_SINK):
            found.violation("unflagged_ambiguity", "batch %s" % batch)
        if row["auth_hold"]:
            if any(a["batch"] == batch and a["received_ns"] > expect.get("hold_ns", 0)
                   for a in arrivals):
                found.violation("held_delivered", "batch %s" % batch)
        elif row["outcome"] is None and expect.get("drained", True):
            found.violation("not_drained", "batch %s" % batch)


def _check_sink(evidence, expect, shapes, found):
    arrivals = evidence["arrivals"]
    for marker, name in SINK_LOG_MARKERS:
        if marker in evidence["sink_log"]:
            found.void(name, marker)
    ready = [line.split() for line in evidence["sink_log"].splitlines()
             if line.startswith("SINK_READY ")]
    starts = expect.get("sink_starts", 1)
    if len(ready) != starts or any("arrivals=on" not in line for line in ready):
        found.void("evidence_missing",
                   "sink_log needs %s SINK_READY lines with arrivals=on" % starts)
    for name in FIDELITY:
        if not isinstance(evidence["reconcile"].get(name), list):
            found.void("evidence_missing", "reconcile.%s" % name)
    status = evidence["arrival_status"]
    if status.get("failed") != 0:
        found.void("arrival_write_failed", "failed=%s" % status.get("failed"))
    if status.get("rows") != len(arrivals):
        found.void("evidence_missing", "arrival rows differ from the sink's count")

    routed = Counter(a["route"] for a in arrivals if a["route"] is not None)
    planned = {k: v for k, v in expect.get("route_hits", {}).items() if v != 0}

    def as_planned(counts):
        return set(counts) == set(planned) and all(
            planned[k] is None or counts[k] == planned[k] for k in planned)

    if not as_planned(dict(routed)):
        found.void("fault_not_observed", "arrival route hits %s" % dict(routed))
    routes = evidence.get("routes")
    if routes is not None:
        if routes["overflow"]:
            found.void("route_overflow", "routes overflow")
        counted = {r["id"]: r["requests"] for r in routes["routes"] if r["requests"]}
        # A count the plan leaves open must still agree with the arrivals.
        if not as_planned(counted) or counted != dict(routed):
            found.void("fault_not_observed", "route counts %s" % counted)
    elif planned:
        found.void("evidence_missing", "routes")

    if not expect.get("registry", True):
        return {}
    attempts = {a["id"]: a for a in evidence["attempts"]}
    for key, attempt in attempts.items():
        if attempt["state"] == "open":
            found.void("attempt_still_open", "%s may still commit" % key)
    arrived = set()
    for row in arrivals:
        arrived.add(row["attempt"])
        attempt = attempts.get(row["attempt"])
        if attempt is None:
            found.void("ambiguous_attribution", "arrival %s has no attempt" % row["id"])
        elif attempt["state"] == "refused" and row["mode"] not in REFUSING:
            found.void("sink_commit_failed", "attempt %s was to store" % row["attempt"])
    for key, attempt in attempts.items():
        # A probe's fence of an unseen ID is `refused` with no status.
        fence = attempt["state"] == "refused" and attempt["http_status"] is None
        if not fence and key not in arrived:
            found.void("attempt_without_arrival", key)
    return attempts


def _check_lost_replies(evidence, expect, delivered, attempts, found):
    planned = expect.get("lost_replies")
    if planned is None:
        if any(a["mode"] in LOSING for a in evidence["arrivals"]):
            found.void("bad_expectation", "lost_replies not declared")
        return
    consumer = evidence.get("consumer")
    if consumer is None:
        found.void("evidence_missing", "consumer")
        return
    registry = expect.get("registry", True)
    arrivals = evidence["arrivals"]
    dropped, hung = Counter(), 0
    for row in arrivals:
        attempt = attempts.get(row["attempt"])
        if row["mode"] == "commit_then_drop_reply":
            if not registry or (attempt and attempt["state"] == "committed"):
                dropped[row["batch"]] += 1
        elif row["mode"] == "hang" and attempt and attempt["state"] == "aborted":
            hung += 1
    unreplied = Counter()
    for (batch, seq), copies in delivered.items():
        unreplied[batch, seq] = sum(c["replied_ns"] is None for c in copies)
    for row in arrivals:
        for seq in _seqs(row["first_seq"], row["last_seq"]) if row["batch"] else ():
            if unreplied[row["batch"], seq] != dropped[row["batch"]]:
                found.void("lost_reply_disagreement", "batch %s" % row["batch"])
    shown = sum(dropped.values()) + hung
    faulted = sum(a["mode"] in LOSING for a in arrivals)
    if not planned == shown == faulted == consumer["ambiguous"]:
        found.void("lost_reply_disagreement",
                   "planned %s, arrivals %s, shown %s, consumer %s"
                   % (planned, faulted, shown, consumer["ambiguous"]))


def _commit_time_known(copy, batch_attempts, by_time, found):
    """Whether `copy` was committed at or before `by_time`."""
    low = high = copy["committed_ns"]
    if not low:
        # Committed before a crash stopped `finalize`: the registry's end of
        # whichever attempt of this batch committed it.
        ends = [a["terminal_ns"] for a in batch_attempts if a["state"] == "committed"]
        if not ends:
            found.void("timing_ambiguous", "a delivery has no commit time")
            return True
        low, high = min(ends), max(ends)
    if low <= by_time < high:
        found.void("timing_ambiguous", "a delivery may follow the sample")
    return low <= by_time


def _check_samples(evidence, sends, ordered, shapes, delivered, rows, attempts,
                   lost, refusals, found):
    samples = evidence.get("samples")
    if samples is None:
        return
    ids = evidence.get("tenant_ids")
    if ids is None:
        found.void("evidence_missing", "tenant_ids")
        return
    batch_attempts = defaultdict(list)
    for row in evidence["arrivals"]:
        if row["attempt"] in attempts:
            batch_attempts[row["batch"]].append(attempts[row["attempt"]])
    for batch, row in rows.items():
        if ((row["outcome"] is not None and row["outcome_ns"] is None)
                or (row["auth_hold"] and row["auth_hold_ns"] is None)):
            found.void("timing_ambiguous", "batch %s settled at no time" % batch)
    sampled = {(s["tenant"], s["signal"]) for s in samples}
    for pair, acked in ordered.items():
        if samples and acked and pair not in sampled:
            found.void("evidence_missing", "samples of %s/%s" % pair)

    def delivered_by(batch, seq, end):
        return any(_commit_time_known(c, batch_attempts[batch], end, found)
                   for c in delivered.get((batch, seq), ()))

    highest = {}
    for sample in sorted(samples, key=lambda s: s["end_ns"]):
        pair, end = (sample["tenant"], sample["signal"]), sample["end_ns"]
        where = "%s/%s at %s" % (pair + (end,))
        if ids.get(sample["tenant"]) is None:
            found.void("evidence_missing", "tenant_ids of %s" % sample["tenant"])
        elif sample["reported_tenant"] != ids[sample["tenant"]]:
            found.violation("tenant_mismatch", where)
        positions = (sample["committed"], sample["indexed"])
        before = highest.get(pair, (0, 0))
        if positions[0] < before[0] or positions[1] < before[1]:
            found.violation("position_regressed", where)
        highest[pair] = (max(before[0], positions[0]), max(before[1], positions[1]))

        own = [s for s in sends if (s["tenant"], s["signal"]) == pair]
        acked_before = sum(s["http_status"] == 200 and s["reply_ns"] <= sample["start_ns"]
                           for s in own)
        started = sum(s["sent_ns"] <= end and not (refusals and _refusal(s))
                      for s in own)
        if not acked_before <= sample["committed"] <= started:
            found.violation("committed_out_of_bounds", where)

        indexed = sample["indexed"]
        if indexed > sample["committed"]:
            found.violation("index_overclaim", where)
        if sample["completeness"] == "complete":
            gap = sample["faulted"]
            for row in rows.values():
                if (row["tenant"], row["signal"]) != pair or row["tenant_seq"] > indexed:
                    continue
                if row["outcome"] not in (None, 1) and (row["outcome_ns"] or 0) <= end:
                    gap = True
                if row["auth_hold"] and (row["auth_hold_ns"] or 0) <= end:
                    gap = True
            if gap:
                found.violation("completeness_false", where)

        if not indexed:
            continue
        acked = ordered.get(pair)
        if acked is None:
            found.void("unmapped_row", "no tenant_seq order for %s/%s" % pair)
            continue
        if indexed > len(acked):
            found.violation("index_overclaim", where)
            continue
        required = Counter(seq for send in acked[:indexed]
                           for seq in _seqs(send["first_seq"], send["last_seq"]))
        # A position with a retained row names its batch: no copy of the same
        # sequences stands in for it.
        named = Counter()
        for batch, row in rows.items():
            if (row["tenant"], row["signal"]) != pair or row["tenant_seq"] > indexed:
                continue
            settled = (
                (row["outcome"] is not None and (row["outcome_ns"] or 0) <= end)
                or (row["auth_hold"] and (row["auth_hold_ns"] or 0) <= end))
            for seq in _seqs(shapes[batch][2], shapes[batch][3]):
                named[seq] += 1
                # A record that is never accounted for is already reported lost.
                if not (settled or pair + (seq,) in lost
                        or delivered_by(batch, seq, end)):
                    found.violation("index_overclaim", where)
        # The other positions' rows were deleted as accepted, so each needs a
        # delivery of its own batch.
        for seq, count in required.items():
            need = count - named[seq]
            if need <= 0 or pair + (seq,) in lost:
                continue
            others = [b for b, shape in shapes.items() if b not in rows
                      and shape[:2] == pair and shape[2] <= seq <= shape[3]]
            shown = sum(delivered_by(b, seq, end) for b in others)
            if shown < need:
                found.violation("index_overclaim", where)
            elif shown < len(others) and count < sum(
                    s["sent_ns"] <= end and s["first_seq"] <= seq <= s["last_seq"]
                    for s in own):
                # A later copy may be the one stored.
                found.void("ambiguous_attribution",
                           "which copy of %s/%s/%s is indexed" % (pair + (seq,)))


def _check_attempt_samples(evidence, expect, attempts, found):
    if expect.get("accounting") == "probe":
        # A probe learns of a commit, so it never sends that batch again.
        committed = set()
        for row in sorted(evidence["arrivals"], key=lambda a: a["received_ns"]):
            if row["batch"] in committed:
                found.violation("resent_after_commit", "batch %s" % row["batch"])
            attempt = attempts.get(row["attempt"])
            if attempt and row["batch"] and attempt["state"] == "committed":
                committed.add(row["batch"])
        spans = defaultdict(list)
        for row in evidence["arrivals"]:
            attempt = attempts.get(row["attempt"])
            if attempt and row["batch"]:
                end = attempt["terminal_ns"]
                spans[row["batch"]].append(
                    (attempt["started_ns"], float("inf") if end is None else end))
        for batch, times in spans.items():
            latest = 0
            for start, end in sorted(times):
                if start < latest:
                    found.violation("concurrent_attempt", "batch %s" % batch)
                latest = max(latest, end)
    samples = evidence.get("attempt_samples")
    if not samples:
        return
    if not expect.get("registry", True):
        found.void("evidence_missing", "attempt samples need the registry")
        return
    samples = sorted(samples, key=lambda s: s["t_ns"])
    for before, after in zip(samples, samples[1:]):
        for key in set(before["attempts"]) - set(after["attempts"]):
            end = attempts.get(key, {}).get("terminal_ns")
            if end is None or end > after["t_ns"]:
                found.violation("released_before_evidence", key)
    if samples[-1]["attempts"]:
        found.violation("capacity_not_returned", "%s outstanding at the end"
                        % len(samples[-1]["attempts"]))


def _explained(diff, violations):
    """Whether losses, open rows and held batches that reached the sink, each
    already reported, account for the whole difference in class counts."""
    if sum(diff.values()):
        return False
    into = set()
    if "acked_missing" in violations or "genuine_copy_lost" in violations:
        into.add("missing")
    if "not_drained" in violations:
        into.add("open")
    if "held_delivered" in violations and diff["stored"] <= -diff["held"]:
        into.add("stored")
    return {name for name, change in diff.items() if change > 0} <= into


def judge(evidence, expect):
    found = _Findings()
    if not _check_expect(expect, found):
        return found.result()
    required = list(REQUIRED) + list(expect.get("requires", ()))
    if expect.get("registry", True):
        required.append("attempts")
    absent = [key for key in required if evidence.get(key) is None]
    absent += [key for key in expect.get("requires", ())
               if key not in absent and not evidence.get(key)]
    if absent:
        for key in absent:
            found.void("evidence_missing", key)
        return found.result()

    wall = evidence["clock"][1][0] - evidence["clock"][0][0]
    mono = evidence["clock"][1][1] - evidence["clock"][0][1]
    if abs(wall - mono) > MAX_CLOCK_DRIFT_NS:
        found.void("clock_step", "wall and monotonic differ by %s ns" % (wall - mono))

    sends = _sends(evidence["ledger"], found)
    refusals = expect.get("intake_refusals", False)
    ordered = _acked_in_order(sends, refusals)
    shapes = _batches(evidence["arrivals"], found)
    attempts = _check_sink(evidence, expect, shapes, found)
    rows = _retained(evidence["log"], shapes, ordered, found)
    arrived, shared = _owners(evidence["arrivals"], found)
    delivered, owned = _delivered(evidence["deliveries"], shapes, arrived, found)
    classes, lost = _check_copies(sends, shapes, delivered, rows,
                                  evidence["rejections"], expect, found)
    _check_owned(evidence["arrivals"], owned, shared, attempts,
                 evidence["rejections"], lost, expect.get("registry", True), found)
    _check_rows(evidence["arrivals"], delivered, rows, expect, found)
    _check_lost_replies(evidence, expect, delivered, attempts, found)
    _check_samples(evidence, sends, ordered, shapes, delivered, rows, attempts,
                   lost, refusals, found)
    _check_attempt_samples(evidence, expect, attempts, found)
    for name in FIDELITY:
        if evidence["reconcile"].get(name):
            found.violation(name, str(evidence["reconcile"][name][:5]))

    # Counts are judged last, against the findings that move records between
    # classes.
    wanted = expect.get("classes")
    if wanted is not None:
        diff = {name: classes[name] - wanted.get(name, 0) for name in CLASSES}
        if any(diff.values()) and not _explained(diff, found.violations):
            found.violation("class_count_mismatch", str(classes))
    copies = Counter()
    for (batch, _), physical in delivered.items():
        copies[batch] = max(copies[batch], len(physical))
    return found.result(classes, dict(copies))
