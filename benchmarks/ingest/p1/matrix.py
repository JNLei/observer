"""P1 TEST-057: bounded ACK throughput by batch size and tenant count, with no
pass or fail line. Reuses compare.py functions and the binaries unchanged; only
chooses batch size and tenant names. macOS only; synthetic, loopback.

    python3 -I matrix.py REPO_ROOT OUT_DIR

OUT_DIR needs synccount.c built as synccount.dylib; the release binaries must
be built. A third argument runs one cell only."""
import json, os, sys, time
from pathlib import Path
from types import SimpleNamespace as NS
repo, out = Path(sys.argv[1]), Path(sys.argv[2]).resolve()
sys.path.insert(0, str(repo / "benchmarks/ingest/p1"))
import compare as c

def cell(ctx, signal, batch, tenants):
    c.TENANTS = tuple("abcd"[:tenants])          # who gets provisioned
    records = 2000 if batch == 1 else 8000       # total over all tenants
    per = records // tenants
    streams = tuple((t, signal) for t in c.TENANTS)
    corpus = ["--plain-body=true"]
    label = f"{signal}-b{batch}-t{tenants}"
    with c.started(ctx, "observer", label) as (t, arm):
        # 4 requests in flight in total (Observer has 4 decoders).
        launched, paths = [], []
        t0 = time.time_ns()
        import subprocess
        for tenant, sig in streams:
            ledger = t.dir / f"ledger-{tenant}-{sig}.jsonl"
            cmd = [ctx.bin, "gen", "--run", t.run_id, "--seed", str(ctx.seed), "--arm", "observer",
                   "--tenant", tenant, "--signal", sig, "--records", str(per), "--batch", str(batch),
                   "--endpoint", f"http://127.0.0.1:{arm.port(tenant)}", "--ledger", str(ledger),
                   "--concurrency", str(4 // tenants), "--gzip=true", "--summary=true",
                   "--token", arm.token(tenant)] + corpus
            launched.append(subprocess.Popen(cmd, cwd=t.dir, stdout=subprocess.PIPE,
                                             stderr=subprocess.DEVNULL, text=True))
            paths.append(ledger)
        wire = 0
        try:
            for p in launched:
                o, _ = p.communicate(timeout=320)
                c.rig.require(p.returncode == 0, "generator failed")
                wire += json.loads(o)["wire_bytes"]
        finally:
            for p in launched:
                if p.poll() is None:
                    p.kill(); p.wait()
        t.ledgers += paths
        rows = c.flat(c.results(paths))
        ok = [r for r in rows if r["outcome"] == "success"]
        acked = sum(r["last_seq"] - r["first_seq"] + 1 for r in ok)
        drained = c.wait_idle(t, arm, acked) if ok else False
        t1 = max((r["reply_ns"] for r in ok), default=0)
        s0 = min(r["sent_ns"] for r in rows)
        secs = (t1 - s0) / 1e9 if ok else 0
        verdict = c.reconcile(t, arm, corpus)
        lat = sorted(r["reply_ns"] - r["sent_ns"] for r in ok)
        pct = lambda q: round(c.percentile(lat, q) / 1e6, 1) if lat else None
        row = {"signal": signal, "batch": batch, "tenants": tenants, "records": records,
               "requests": len(rows), "outcomes": c.outcomes(rows), "acked_records": acked,
               "ack_seconds": round(secs, 2),
               "records_per_s": round(acked / secs) if secs else None,
               "mb_per_s": round(wire * (acked / records) / secs / 1e6, 2) if secs else None,
               "ack_ms": [pct(50), pct(95), pct(99), pct(100)],
               "drained": drained, "findings": c.findings(verdict),
               "load_average": round(os.getloadavg()[0], 2)}
    print(json.dumps(row), flush=True)
    return row

def main():
    out.mkdir(parents=True, exist_ok=True)
    ctx = c.Ctx(NS(bin=repo / "target/release/p1-bench", observe=repo / "target/release/observer-observe",
                   collector=None, shim=out / "synccount.dylib", seed=42), out)
    cells = [(s, b, n) for s, bs in (("logs", (1, 20, 100)), ("traces", (1, 10, 20)))
             for b in bs for n in (1, 2, 4)]
    if len(sys.argv) > 3:
        cells = [("logs", 20, 4)]
    rows = []
    try:
        for x in cells:
            try:
                rows.append(cell(ctx, *x))
            except Exception as e:
                rows.append({"cell": x, "error": f"{type(e).__name__}: {e}"}); print(rows[-1], flush=True)
            (out / "result.json").write_text(json.dumps(rows, indent=1) + "\n")
    finally:
        c.rig.reap_owned()
main()
