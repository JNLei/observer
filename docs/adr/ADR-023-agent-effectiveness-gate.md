# ADR-023 — Paired held-out agent-effectiveness gate

**Status:** PROPOSED; direction CONFIRMED (documentation only; nothing implemented).

## Context

The owner authorized LLM agents as primary investigators with measurable
benefits. Better telemetry tools do not automatically improve diagnosis, so the
claim must be tested against conventional tools on held-out incidents.

## Decision

Judge agent value by paired, repeated, held-out incidents against conventional
tools (REQ-047). Same model version, prompt frame, incident data, redaction,
total budget and tuning effort. The conventional arm C gets competent native
query tools and documentation over the same retained data. Arms: C, O0 (typed
search + trace lookup), O1 (O0 + promoted fields/indexes/`aggregate`), O2 (O1 +
relationships and change context), O3 (O2 + `compare`/`sample_failures`/skeletons),
and O3-minus-X leave-one-out arms. Keep per-call deadline and scan budget equal.

Hold out whole fault types and services, not just instances. Score the primary
supported solve (correct component, fault type, onset, and every key claim
resolves to an authorized supporting record), evidence validity, abstention,
false accusation, tokens per solve (all tokens, split input/cached/output), and
effort. Structured answers are scored by code; free text by blinded human review
with agreement reported. Pair by incident, repeat each arm five times, report
paired confidence intervals and inconclusive cases, resample by incident.

Proposed gate (PROPOSED, no approved margin exists): pass if O3 meets either
(a) the lower bound of the supported-solve gain over C is above zero with tokens
per solve no worse, or (b) supported solve is within 10 points of C with tokens
per solve at least 30% lower; and false accusations are not higher. A solve rate
10 points lower than baseline does not pass. The gate requires at least baseline
accuracy, supported solves and evidence validity, no worse false certainty, and a
demonstrated benefit. Use a 10-point margin, start at 100 held-out incidents,
recompute after a pilot.

## Alternatives

- **Unpaired or non-held-out comparison:** rejected because it cannot separate
  tooling benefit from evaluation-set leakage or tuning.

## Consequences

- A falsifiable, cost-aware claim about agent value; the leave-one-out arms show
  which mechanisms still matter at the end.

## Supersedes

Extends ADR-BENCH-01.

## Validation

TEST-068 (agent gate), including ablations. All NOT RUN.

## Owner decision needed

G5 (held-out set and spending) before opening the set. The 10-point margin and
5-repeats design are proposals, not approved.
