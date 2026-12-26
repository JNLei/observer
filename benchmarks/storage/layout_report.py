#!/usr/bin/env python3
"""The TEST-064 layout experiment's results.

    layout_report.py collect <run-dir>... <out-dir>
    layout_report.py tables <out-dir>
    layout_report.py summary <out-dir>

`collect` reads the runs that scripts/bench-layout.sh wrote and keeps what the
tables need: results.jsonl (one line per cell), midnight.jsonl, settings.json
and machine.txt. `tables` prints every Markdown table from those files alone,
and `summary` the headline ones. Where a cell was repeated, a table gives the
median and the range.
"""

import json
import statistics
import sys
from pathlib import Path

LAYOUTS = ["l1", "l2", "l3", "l4"]
SIGNALS = ["logs", "spans"]
STATES = ["as_loaded", "merged"]
# The trial server's memory limit, unless a run raised it.
DEFAULT_MEMORY = str(4 << 30)


def query(entry):
    """One class of one state, without what the tables do not use."""
    kept = {
        "wrong": entry["wrong_answers"],
        "returned": round(entry["returned_mean"], 1),
    }
    if "latency_ms" in entry:
        read = entry.get("read", {})
        kept.update(entry["latency_ms"])
        kept["read_rows"] = round(read.get("read_rows", 0))
        kept["read_bytes"] = round(read.get("read_bytes", 0))
        if "lookup" in read:
            kept["lookup_read_rows"] = round(read["lookup"]["read_rows"])
    if "queries_per_second" in entry:
        kept["qps"] = round(entry["queries_per_second"])
    if "plan" in entry:
        kept["granules"] = round(entry["plan"]["selected_granules"], 2)
        kept["initial_granules"] = round(entry["plan"]["initial_granules"], 1)
    return kept


def state(entry):
    tables = entry["sizes"]["tables"]
    kept = {
        "written": {
            k: entry["written"][k]
            for k in (
                "first_bytes",
                "merge_bytes",
                "written_over_first",
                "written_over_record_protobuf",
            )
        },
        "tables": tables,
        "codecs": entry["sizes"].get("codecs"),
        "granules": entry["sizes"]["granules"],
        "large_tenant": entry["sizes"]["large_tenant"],
        "queries": {k: query(v) for k, v in entry["queries"].items()},
    }
    if "optimize_seconds" in entry:
        kept["optimize_seconds"] = round(entry["optimize_seconds"], 1)
    if "without_collapse" in entry:
        kept["without_collapse"] = {
            k: query({**v, "returned_mean": 0})
            for k, v in entry["without_collapse"].items()
        }
    if "bloom_0001" in entry:
        bloom = entry["bloom_0001"]
        kept["bloom_0001"] = {
            "records": bloom["sizes"]["tables"]["records"],
            "queries": {k: query(v) for k, v in bloom["queries"].items()},
        }
    return kept


def agree(kept, found, where):
    """Add what `found` holds to `kept`; what both hold must be equal. A later
    runner records more settings than an earlier one."""
    for name, value in found.items():
        if isinstance(value, dict):
            agree(kept.setdefault(name, {}), value, where)
        elif kept.setdefault(name, value) != value:
            sys.exit(f"{where}: {name} differs from an earlier run")


def collect(run_dirs, out_dir):
    out_dir.mkdir(parents=True, exist_ok=True)
    cells, midnight, settings = [], [], {}
    for path in (p for d in run_dirs for p in sorted(d.glob("*.json"))):
        run = json.loads(path.read_text())
        if "states" not in run:
            midnight.append(run)
            continue
        codec = run.get("codec", "server default")
        key = f"{run['signal']}-{run['layout']}"
        if codec != "server default":
            key += f"-{codec}"
        if "max_server_memory_usage" in run["settings"]["server"]:
            limit = run["settings"]["server"]["max_server_memory_usage"]
            if limit != DEFAULT_MEMORY:
                key += f"-memory-{limit}"
        agree(settings.setdefault(key, {}), run["settings"], f"{path.name}: {key}")
        cell = {
            k: run[k]
            for k in ("signal", "layout", "rows", "repeat", "data", "bulk")
        }
        cell["codec"] = codec
        cell["server_memory"] = int(run["settings"]["server"]["max_server_memory_usage"])
        cell["states"] = {s: state(run["states"][s]) for s in STATES}
        cell["replay"] = run["replay"]
        small = run["small"]
        cell["small"] = {
            "inserts": small["inserts"],
            "load": small["load"],
            "written": {
                k: small["written"][k]
                for k in ("written_over_first", "written_over_record_protobuf")
            },
            "by_table": small["written"]["tables"],
            "tables": small["sizes"]["tables"],
            "delayed_inserts": small["delayed_inserts"],
            "rejected_inserts": small["rejected_inserts"],
        }
        cell["phase_seconds"] = run["phase_seconds"]
        cell["free_gib_before"] = run["free_gib_before"]
        cells.append(cell)
    order = lambda c: (c["rows"], c["codec"], c["signal"], c["layout"], c["repeat"])
    cells.sort(key=order)
    compact = lambda v: json.dumps(v, separators=(",", ":"), sort_keys=True)
    (out_dir / "results.jsonl").write_text(
        "".join(compact(c) + "\n" for c in cells)
    )
    (out_dir / "midnight.jsonl").write_text(
        "".join(compact(m) + "\n" for m in midnight)
    )
    (out_dir / "settings.json").write_text(
        json.dumps(settings, indent=1, sort_keys=True) + "\n"
    )
    for name in ("machine.txt", "runs.txt", "failed.txt", "not-run.txt"):
        texts = [(d / name).read_text() for d in run_dirs if (d / name).exists()]
        if texts:
            (out_dir / name).write_text("\n".join(texts))
    print(f"{len(cells)} cells, {len(midnight)} midnight runs")


def number(value):
    if value >= 1000:
        return f"{value:,.0f}"
    if value >= 100:
        return f"{value:.0f}"
    if value >= 10:
        return f"{value:.1f}"
    return f"{value:.2f}"


def spread(values):
    """The median of the repeats and, when they differ, their range."""
    if not values:
        return "–"
    low, high = number(min(values)), number(max(values))
    middle = number(statistics.median(values))
    return middle if low == high else f"{middle} ({low}–{high})"


def table(head, rows):
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for row in rows:
        print("| " + " | ".join(row) + " |")
    print()


def groups_of(cells):
    """Row counts and codecs, the server's own codec choice first."""
    found = {(c["rows"], c["codec"]) for c in cells}
    return sorted(found, key=lambda g: (g[0], g[1] != "server default"))


def limit_note(group):
    """Says which cells did not run under the usual memory limit."""
    raised = {
        (name.upper(), c["server_memory"])
        for name, cells in group.items()
        for c in cells
        if c["server_memory"] != int(DEFAULT_MEMORY)
    }
    for name, limit in sorted(raised):
        print(
            f"{name} ran with a server memory limit of {limit / 2**30:g} GiB, "
            f"the others with {int(DEFAULT_MEMORY) / 2**30:g} GiB.\n"
        )


def tables(out_dir):
    lines = (out_dir / "results.jsonl").read_text().splitlines()
    cells = [json.loads(line) for line in lines]
    for rows, codec in groups_of(cells):
        for signal in SIGNALS:
            group = {}
            for cell in cells:
                if (cell["rows"], cell["codec"], cell["signal"]) == (rows, codec, signal):
                    group.setdefault(cell["layout"], []).append(cell)
            if group:
                print(f"### {signal}, {rows / 1e6:g}M rows, codec: {codec}\n")
                limit_note(group)
                signal_tables(group)
    path = out_dir / "midnight.jsonl"
    runs = [json.loads(line) for line in path.read_text().splitlines()]
    if runs:
        print("### Kills while batches crossed midnight\n")
        found = "unacknowledged_found"
        table(
            [
                "signal",
                "layout",
                "kills",
                "acknowledged",
                "not acknowledged",
                "of those: nothing stored",
                "both days",
                "one day only",
                "other",
                "acknowledged not whole",
                "not exact after retry",
                "rows outside lookup",
            ],
            [
                [
                    r["signal"],
                    r["layout"].upper(),
                    str(r["kills"]),
                    str(r["acknowledged_batches"]),
                    str(r["unacknowledged_batches"]),
                    str(r[found]["nothing"]),
                    str(r[found]["both_days_whole"]),
                    str(r[found]["one_day_whole"]),
                    str(r[found]["other"]),
                    str(r["acknowledged_batches_not_whole"]),
                    str(r["not_exact_after_retry"]),
                    str(r["stored_rows_outside_lookup"]),
                ]
                for r in runs
            ],
        )


def signal_tables(group):
    layouts = [name for name in LAYOUTS if name in group]
    head = ["", *(name.upper() for name in layouts)]

    def row(label, value):
        return [label, *(spread([value(c) for c in group[n]]) for n in layouts)]

    def parts(c, s):
        return sum(t["parts"] for t in c["states"][s]["tables"].values())

    print(f"Repeats: {', '.join(f'{n.upper()} {len(group[n])}' for n in layouts)}.\n")
    bulk = lambda to, key: lambda c: c["bulk"][to][key]
    small = lambda to, key: lambda c: c["small"]["load"][to][key]
    table(
        head,
        [
            row("bulk rows/s to last reply", bulk("to_last_reply", "rows_per_second")),
            row(
                "bulk rows/s to merges finished",
                bulk("to_merges_finished", "rows_per_second"),
            ),
            row(
                "bulk row MB/s to last reply",
                bulk("to_last_reply", "row_megabytes_per_second"),
            ),
            row(
                "bulk row MB/s to merges finished",
                bulk("to_merges_finished", "row_megabytes_per_second"),
            ),
            row("20-row rows/s to last reply", small("to_last_reply", "rows_per_second")),
            row(
                "20-row rows/s to merges finished",
                small("to_merges_finished", "rows_per_second"),
            ),
            row(
                "20-row MB/s to last reply",
                small("to_last_reply", "row_megabytes_per_second"),
            ),
            row(
                "20-row MB/s to merges finished",
                small("to_merges_finished", "row_megabytes_per_second"),
            ),
        ],
    )

    def written(s, key):
        return lambda c: c["states"][s]["written"][key]

    table(
        head,
        [
            row("write amplification, as loaded", written("as_loaded", "written_over_first")),
            row("write amplification, after full merge", written("merged", "written_over_first")),
            row(
                "written / raw protobuf, as loaded",
                written("as_loaded", "written_over_record_protobuf"),
            ),
            row(
                "written / raw protobuf, after full merge",
                written("merged", "written_over_record_protobuf"),
            ),
            row(
                "20-row inserts: write amplification",
                lambda c: c["small"]["written"]["written_over_first"],
            ),
            row(
                "20-row inserts: written / raw protobuf",
                lambda c: c["small"]["written"]["written_over_record_protobuf"],
            ),
        ],
    )

    for s in STATES:

        def size(key, table_name="records", scale=1024, s=s):
            return lambda c: c["states"][s]["tables"].get(table_name, {}).get(key, 0) / scale

        print(f"Sizes, {s.replace('_', ' ')} (KiB unless said):\n")
        rows_ = [
            row("active parts", lambda c, s=s: parts(c, s)),
            row("rows table on disk, MiB", size("bytes_on_disk", scale=1 << 20)),
            row("primary key on disk", size("primary_key_size")),
            row("primary key in memory", size("primary_key_bytes_in_memory")),
            row("marks", size("marks_bytes")),
            row(
                "skip indexes and their marks",
                lambda c, s=s: (
                    c["states"][s]["tables"]["records"]["secondary_indices_compressed_bytes"]
                    + c["states"][s]["tables"]["records"]["secondary_indices_marks_bytes"]
                )
                / 1024,
            ),
            row("lookup table on disk, all of it", size("bytes_on_disk", "traces")),
            row("granules", lambda c, s=s: c["states"][s]["granules"]["count"]),
            row("median rows in a granule", lambda c, s=s: c["states"][s]["granules"]["median_rows"]),
            row("large tenant rows", lambda c, s=s: c["states"][s]["large_tenant"]["rows"]),
            row("large tenant granules", lambda c, s=s: c["states"][s]["large_tenant"]["granules"]),
        ]
        table(head, rows_)

    classes = sorted(group[layouts[0]][0]["states"]["as_loaded"]["queries"])
    for s in STATES:
        for key, label, scale in [
            ("p99", "p99 ms", 1),
            ("p50", "p50 ms", 1),
            ("read_rows", "rows read per query", 1),
            ("read_bytes", "MB read per query", 1e6),
            ("granules", "granules the plan selects in the rows table", 1),
        ]:
            print(f"{label}, {s.replace('_', ' ')}:\n")
            table(
                head,
                [
                    row(k, lambda c, k=k: c["states"][s]["queries"][k][key] / scale)
                    for k in classes
                ],
            )

    print("Collapse, after full merge (with it / without it):\n")
    collapsed = sorted(group[layouts[0]][0]["states"]["merged"]["without_collapse"])
    out = []
    for k in collapsed:
        line = [k]
        for n in layouts:
            merged = [c["states"]["merged"] for c in group[n]]
            pair = lambda key, scale: " / ".join(
                number(statistics.median(m[part][k][key] for m in merged) / scale)
                for part in ("queries", "without_collapse")
            )
            line.append(f"{pair('p99', 1)} ms; {pair('read_bytes', 1e6)} MB")
        out.append(line)
    table(head, out)

    if "l2" in group:
        print("L2 trace lookups, Bloom filter at 1% / 0.1% false positives:\n")
        out = []
        for s in STATES:
            entries = [c["states"][s] for c in group["l2"]]
            for k in sorted(entries[0]["bloom_0001"]["queries"]):
                line = [s.replace("_", " "), k]
                for key, scale in [("p99", 1), ("read_rows", 1), ("read_bytes", 1e6), ("granules", 1)]:
                    line.append(
                        " / ".join(
                            number(statistics.median(v[k][key] for v in values) / scale)
                            for values in (
                                [e["queries"] for e in entries],
                                [e["bloom_0001"]["queries"] for e in entries],
                            )
                        )
                    )
                out.append(line)
        table(["state", "class", "p99 ms", "rows read", "MB read", "granules"], out)
        for s in STATES:
            sizes = [
                (
                    e["tables"]["records"]["secondary_indices_compressed_bytes"],
                    e["bloom_0001"]["records"]["secondary_indices_compressed_bytes"],
                )
                for e in (c["states"][s] for c in group["l2"])
            ]
            at_1 = spread([a / 1024 for a, _ in sizes])
            at_01 = spread([b / 1024 for _, b in sizes])
            print(f"Skip index data, {s.replace('_', ' ')}: {at_1} KiB at 1%, {at_01} KiB at 0.1%.\n")

    wrong = 0
    for entries in group.values():
        for c in entries:
            for s in STATES:
                st = c["states"][s]
                sets = [st["queries"], st.get("without_collapse", {})]
                sets.append(st.get("bloom_0001", {}).get("queries", {}))
                wrong += sum(q["wrong"] for qs in sets for q in qs.values())
            if c["replay"]:
                wrong += sum(c["replay"]["wrong_answers"].values())
    print(f"Wrong answers across these cells: {wrong}.\n")


def summary(out_dir):
    """One table per row count, codec and signal."""
    lines = (out_dir / "results.jsonl").read_text().splitlines()
    cells = [json.loads(line) for line in lines]
    for rows, codec in groups_of(cells):
        for signal in SIGNALS:
            group = {}
            for c in cells:
                if (c["rows"], c["codec"], c["signal"]) == (rows, codec, signal):
                    group.setdefault(c["layout"], []).append(c)
            if not group:
                continue
            layouts = [name for name in LAYOUTS if name in group]
            repeats = ", ".join(f"{n.upper()} {len(group[n])}" for n in layouts)
            print(f"**{signal}, {rows / 1e6:g}M rows, codec {codec}** (repeats: {repeats})\n")
            limit_note(group)

            def row(label, value):
                return [label, *(spread([value(c) for c in group[n]]) for n in layouts)]

            def index_kib(c):
                tables = c["states"]["merged"]["tables"]
                records = tables["records"]
                return (
                    records["primary_key_size"]
                    + records["secondary_indices_compressed_bytes"]
                    + records["secondary_indices_marks_bytes"]
                    + tables.get("traces", {}).get("bytes_on_disk", 0)
                ) / 1024

            out = [
                row(
                    "bulk insert, thousand rows/s to last reply",
                    lambda c: c["bulk"]["to_last_reply"]["rows_per_second"] / 1e3,
                ),
                row(
                    "bulk insert, MB/s to last reply",
                    lambda c: c["bulk"]["to_last_reply"]["row_megabytes_per_second"],
                ),
                row(
                    "bulk insert, thousand rows/s to merges finished",
                    lambda c: c["bulk"]["to_merges_finished"]["rows_per_second"] / 1e3,
                ),
                row(
                    "20-row inserts, thousand rows/s to last reply",
                    lambda c: c["small"]["load"]["to_last_reply"]["rows_per_second"] / 1e3,
                ),
                row(
                    "20-row inserts, thousand rows/s to merges finished",
                    lambda c: c["small"]["load"]["to_merges_finished"]["rows_per_second"] / 1e3,
                ),
                row(
                    "write amplification, bulk, as loaded",
                    lambda c: c["states"]["as_loaded"]["written"]["written_over_first"],
                ),
                row(
                    "write amplification, bulk, after full merge",
                    lambda c: c["states"]["merged"]["written"]["written_over_first"],
                ),
                row(
                    "written / raw protobuf, after full merge",
                    lambda c: c["states"]["merged"]["written"]["written_over_record_protobuf"],
                ),
                row(
                    "write amplification, 20-row inserts",
                    lambda c: c["small"]["written"]["written_over_first"],
                ),
                row(
                    "rows table on disk after full merge, MiB",
                    lambda c: c["states"]["merged"]["tables"]["records"]["bytes_on_disk"] / 2**20,
                ),
                row("indexes after full merge (primary, skip, lookup), KiB", index_kib),
            ]
            table(["", *(n.upper() for n in layouts)], out)
            print("p99 ms / MB read per query, after full merge (p99 as loaded in brackets):\n")
            classes = sorted(group[layouts[0]][0]["states"]["merged"]["queries"])
            out = []
            for k in classes:
                line = [k]
                for n in layouts:
                    merged = [c["states"]["merged"]["queries"][k] for c in group[n]]
                    loaded = [c["states"]["as_loaded"]["queries"][k] for c in group[n]]
                    p99 = number(statistics.median(q["p99"] for q in merged))
                    mb = number(statistics.median(q["read_bytes"] for q in merged) / 1e6)
                    before = number(statistics.median(q["p99"] for q in loaded))
                    line.append(f"{p99} / {mb} ({before})")
                out.append(line)
            table(["query", *(n.upper() for n in layouts)], out)


def main():
    if len(sys.argv) >= 4 and sys.argv[1] == "collect":
        collect([Path(a) for a in sys.argv[2:-1]], Path(sys.argv[-1]))
    elif len(sys.argv) == 3 and sys.argv[1] == "tables":
        tables(Path(sys.argv[2]))
    elif len(sys.argv) == 3 and sys.argv[1] == "summary":
        summary(Path(sys.argv[2]))
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
