#!/bin/sh
# The draft log reads over Loki and then over ClickHouse, for
# `bench-storage.sh --log-reads`, which checks the pins and builds first:
#
#   log-reads-gate.sh <new result directory> <launcher> [<argument>...]
#
# The launcher runs storage-bench with the arguments added here. Each store's start
# is recorded before it is launched, and its exact exit status after. The next store
# starts only if this one passed or failed in an ordinary way, AND its own receipt,
# which was not there before, says that every process it started is gone. Anything
# else, also a cancellation, a deadline, a panic (101) or a kill (137), ends the run:
# what is left is recorded as NOT RUN. This ends no process and looks for none.
set -eu

[ "$#" -ge 2 ] || { printf 'usage: %s <result directory> <launcher>...\n' "$0" >&2; exit 2; }
result_dir=$1
shift
bin=benchmarks/ingest/bin
attempts="$result_dir/attempts.txt"

# A signal to this shell waits for the harness, which gets Ctrl-C itself.
cancelled=
trap 'cancelled=1' INT TERM

say() { printf '%s\n' "$1" | tee -a "$attempts"; }
present() { [ -e "$1" ] || [ -L "$1" ]; }

# Whether exit status $1 of store $2 and the receipt $3 agree, with the report $4, that
# it passed or failed in an ordinary way and left nothing.
confirmed() {
    python3 -I - "$@" <<'PY'
import json
import os
import re
import stat
import sys

status, store, receipt, report = sys.argv[1:]


def refuse(why):
    raise SystemExit(f"{store}: {why}")


def once(pairs):
    keys = [key for key, _ in pairs]
    if len(keys) != len(set(keys)):
        refuse("a key of the receipt is there twice")
    return dict(pairs)


outcome = {"0": "passed", "1": "failed"}.get(status)
if outcome is None:
    refuse("the exit status is not an ordinary one")
try:
    opened = os.open(receipt, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with open(opened, "rb") as file:
        found = os.fstat(opened)
        if not stat.S_ISREG(found.st_mode) or found.st_uid != os.getuid():
            refuse("the receipt is not a file of this user")
        text = file.read(65537)
    if len(text) > 65536:
        refuse("the receipt is too long")
    got = json.loads(text, object_pairs_hook=once)
except (OSError, ValueError, RecursionError):
    refuse("there is no readable receipt")


def account(kind):
    of = got["children"][kind]
    if type(of) is not dict or set(of) != {"started", "reaped", "ended"}:
        refuse("the receipt has another form")
    started, reaped, ended = of["started"], of["reaped"], of["ended"]
    if type(started) is not int or type(reaped) is not int or type(ended) is not list:
        refuse("the receipt has another form")
    if not started == reaped == len(ended):
        refuse(f"not every process of kind {kind} was reaped")
    for how in ended:
        if type(how) is not str or not re.fullmatch(r"(exit|signal) [0-9]{1,3}", how):
            refuse("the receipt has another form")
    return started


if type(got) is not dict or set(got) != {
    "version", "store", "outcome", "closed", "flagged", "descendants", "children",
}:
    refuse("the receipt has another form")
if type(got["version"]) is not int or got["version"] != 1:
    refuse("the receipt has another version")
if got["store"] != store:
    refuse("the receipt is of another store")
if got["outcome"] != outcome:
    refuse("the receipt and the exit status do not agree")
if got["closed"] is not True or got["flagged"] is not False:
    refuse("the cleanup failed or was not finished")
if type(got["children"]) is not dict or set(got["children"]) != {"observe", "store", "tool"}:
    refuse("the receipt has another form")
started = tuple(account(kind) for kind in ("observe", "store", "tool"))
if outcome == "passed":
    # Three inventories, each of three runs of the tool and at most three looks.
    sound = started[:2] == (1, 1) and 9 <= started[2] <= 27
    sound = sound and got["descendants"] == "gone"
elif started == (0, 0, 0):
    sound = got["descendants"] == "none_started"
else:
    # Whether observe and the store left descendants takes both, and the tool.
    sound = started[:2] == (1, 1) and started[2] >= 1 and got["descendants"] == "gone"
if not sound:
    refuse("the receipt does not show that nothing is left")
there = os.path.lexists(report)
if there != (outcome == "passed") or (there and not stat.S_ISREG(os.lstat(report).st_mode)):
    refuse("the report and the exit status do not agree")
PY
}

if present "$attempts"; then
    printf 'NOT RUN: %s is there already\n' "$attempts" >&2
    exit 1
fi
failed=
stopped=
# One after the other, each with a new authority and a new, empty store.
for store in loki clickhouse; do
    report="$result_dir/$store.json"
    receipt="$result_dir/$store.cleanup.json"
    if [ -z "$stopped" ] && { present "$report" || present "$receipt"; }; then
        printf '%s: its report or receipt is there already\n' "$store" >&2
        stopped=1
    fi
    if [ -n "$stopped$cancelled" ]; then
        say "$store NOT RUN"
        failed=1
        continue
    fi
    config=
    if [ "$store" = loki ]; then
        config=benchmarks/storage/loki.yaml
    fi
    say "$store starting"
    if [ -n "$cancelled" ]; then
        say "$store NOT RUN"
        failed=1
        continue
    fi
    status=0
    "$@" --store "$store" --bin "$bin/$store" --log-reads target/release/observer-observe \
        ${config:+--config "$config"} --cleanup "$receipt" --out "$report" || status=$?
    say "$store exit $status"
    [ "$status" = 0 ] || failed=1
    if confirmed "$status" "$store" "$receipt" "$report"; then
        say "$store cleanup confirmed"
    else
        say "$store cleanup NOT CONFIRMED"
        printf 'processes may be left. None was looked for or ended here.\n' >&2
        stopped=1
        failed=1
    fi
done
if [ -n "$failed$cancelled" ]; then
    exit 1
fi
# Both reports hold what was asked and answered. They must not differ there.
python3 -I - "$result_dir/loki.json" "$result_dir/clickhouse.json" <<'PY'
import json
import sys

loki, clickhouse = (json.load(open(path)) for path in sys.argv[1:])
for key in ("results", "refusals", "relabelling_control", "observe_sha256"):
    if loki[key] != clickhouse[key]:
        raise SystemExit(f"the stores differ in {key}")
print(f"the stores agree: {len(loki['results'])} queries, {len(loki['refusals'])} refusals")
PY
