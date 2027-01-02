//! `scripts/log-reads-gate.sh` with a shell in the place of the harness. The shell starts
//! nothing: it leaves the receipt and report of its case and exits as the case says. What
//! matters is which stores the script starts, what it records and how it exits.

use serde_json::{json, Value as Json};
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
};
use storage_bench::children::{Children, Kind};

/// Takes what the script adds for the harness, and plays the case of that store.
const STUB: &str = r#"
case=$1; shift
config=none
while [ "$#" -gt 0 ]; do
    case "$1" in
        --store) store=$2 ;;
        --cleanup) receipt=$2 ;;
        --out) report=$2 ;;
        --config) config=$2 ;;
    esac
    shift 2
done
# Its start is recorded before it is launched.
grep -qx "$store starting" "${report%/*}/attempts.txt" || exit 99
echo "$store $config" >> "$case/ran"
[ ! -e "$case/$store.receipt" ] || cp "$case/$store.receipt" "$receipt"
[ ! -e "$case/$store.report" ] || cp "$case/$store.report" "$report"
. "$case/$store.end"
"#;
const AS_USUAL: &str = "import os, signal, sys
for name in ('SIGINT', 'SIGTERM', 'SIGPIPE'):
    signal.signal(getattr(signal, name), signal.SIG_DFL)
os.execvp(sys.argv[1], sys.argv[1:])";
const LOKI: &str = "loki benchmarks/storage/loki.yaml";
const CLICKHOUSE: &str = "clickhouse none";

fn repository() -> PathBuf {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    here.ancestors().nth(2).unwrap().to_owned()
}

/// What the harness itself writes, for children that have ended.
fn receipt(store: &str, outcome: &str, started: [usize; 3]) -> Json {
    let children = Children::default();
    let kinds = [Kind::Observe, Kind::Store, Kind::Tool];
    for (kind, count) in kinds.into_iter().zip(started) {
        for _ in 0..count {
            drop(children.spawn(kind, &mut Command::new("/usr/bin/true")));
        }
    }
    children.no_descendants();
    children.close();
    assert!(children.clean());
    children.receipt(store, outcome)
}

fn passed(store: &str) -> Json {
    receipt(store, "passed", [1, 1, 9])
}

fn failed(store: &str) -> Json {
    receipt(store, "failed", [1, 1, 5])
}

/// What is wrong, and the change that makes it so.
type Edit = (&'static str, fn(&mut Json));

struct Case {
    directory: PathBuf,
    shell: &'static str,
}

struct Ran {
    /// The stores that were launched, each with its configuration.
    stores: Vec<String>,
    attempts: Vec<String>,
    code: Option<i32>,
    output: String,
}

/// What `sh` is on Linux, also where it is something else.
fn shells() -> impl Iterator<Item = &'static str> {
    let there = |shell: &&str| !shell.starts_with('/') || Path::new(shell).exists();
    ["sh", "/bin/dash"].into_iter().filter(there)
}

impl Case {
    /// Both stores pass, until a test changes it.
    fn new() -> Case {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let (pid, next) = (std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed));
        let directory = std::env::temp_dir().join(format!("obs-lg-{pid}-{next}"));
        fs::create_dir_all(directory.join("results")).unwrap();
        let shell = "sh";
        let case = Case { directory, shell };
        case.write("stub", STUB);
        for store in ["loki", "clickhouse"] {
            case.ends(store, "exit 0", Some(&passed(store)), true);
        }
        case
    }

    fn write(&self, name: &str, text: impl AsRef<[u8]>) {
        fs::write(self.directory.join(name), text).unwrap();
    }

    /// How the harness ends over `store`, and what it leaves.
    fn ends(&self, store: &str, end: &str, receipt: Option<&Json>, report: bool) {
        self.write(&format!("{store}.end"), end);
        for name in ["receipt", "report"] {
            let _ = fs::remove_file(self.directory.join(format!("{store}.{name}")));
        }
        if let Some(receipt) = receipt {
            self.write(&format!("{store}.receipt"), receipt.to_string());
        }
        if report {
            let same = json!({"results": [1], "refusals": [], "relabelling_control": {},
                "observe_sha256": "0"});
            self.write(&format!("{store}.report"), same.to_string());
        }
    }

    fn run(self) -> Ran {
        let results = self.directory.join("results");
        // A shell cannot trap what was ignored when it started, as SIGINT is for a job in the
        // background. So that no case depends on how the tests are run, it is not ignored.
        let output = Command::new("/usr/bin/python3")
            .args(["-I", "-c", AS_USUAL, self.shell])
            .current_dir(repository())
            .arg("scripts/log-reads-gate.sh")
            .arg(&results)
            .arg("/bin/sh")
            .arg(self.directory.join("stub"))
            .arg(&self.directory)
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let lines = |path: PathBuf| -> Vec<String> {
            let text = fs::read_to_string(path).unwrap_or_default();
            text.lines().map(str::to_owned).collect()
        };
        let text = [output.stdout, output.stderr].concat();
        let ran = Ran {
            stores: lines(self.directory.join("ran")),
            attempts: lines(results.join("attempts.txt")),
            code: output.status.code(),
            output: String::from_utf8_lossy(&text).into_owned(),
        };
        fs::remove_dir_all(&self.directory).unwrap();
        ran
    }

    /// The second store is not started, the record says so, and the script fails.
    fn stops(self, what: &str, status: &str) {
        let ran = self.run();
        let text = &ran.output;
        assert_eq!(ran.stores, [LOKI], "{what}: {text}");
        let expected = [
            "loki starting",
            &format!("loki exit {status}"),
            "loki cleanup NOT CONFIRMED",
            "clickhouse NOT RUN",
        ];
        assert_eq!(ran.attempts, expected, "{what}: {text}");
        assert_eq!(ran.code, Some(1), "{what}: {text}");
    }
}

#[test]
fn both_stores_run_when_each_cleanup_is_confirmed() {
    for shell in shells() {
        let mut case = Case::new();
        case.shell = shell;
        let ran = case.run();
        assert_eq!(ran.code, Some(0), "{}", ran.output);
        assert_eq!(ran.stores, [LOKI, CLICKHOUSE]);
        let expected = [
            "loki starting",
            "loki exit 0",
            "loki cleanup confirmed",
            "clickhouse starting",
            "clickhouse exit 0",
            "clickhouse cleanup confirmed",
        ];
        assert_eq!(ran.attempts, expected);
        assert!(ran.output.contains("the stores agree: 1 queries"));
    }
}

/// Only a failure before anything was started goes on, and the script still fails.
#[test]
fn a_failure_goes_on_only_if_nothing_was_started() {
    let nothing = || receipt("loki", "failed", [0, 0, 0]);
    assert_eq!(nothing()["descendants"], "none_started");
    let case = Case::new();
    case.ends("loki", "exit 1", Some(&nothing()), false);
    let ran = case.run();
    assert_eq!(ran.stores, [LOKI, CLICKHOUSE], "{}", ran.output);
    assert_eq!(
        ran.attempts[1..3],
        ["loki exit 1", "loki cleanup confirmed"]
    );
    assert_eq!(ran.code, Some(1));
    assert!(!ran.output.contains("agree"));
    // Each of these is reaped and clean, and says that no descendant is left.
    for started in [
        [1, 0, 0],
        [0, 1, 0],
        [0, 0, 1],
        [1, 1, 0],
        [1, 1, 5],
        [1, 1, 9],
    ] {
        for descendants in [None, Some("none_started"), Some("unverified")] {
            let (case, mut receipt) = (Case::new(), receipt("loki", "failed", started));
            if let Some(descendants) = descendants {
                receipt["descendants"] = json!(descendants);
            }
            case.ends("loki", "exit 1", Some(&receipt), false);
            case.stops(&format!("{started:?} {descendants:?}"), "1");
        }
    }
    let edits: [Edit; 5] = [
        ("gone", |r| r["descendants"] = json!("gone")),
        ("unverified", |r| r["descendants"] = json!("unverified")),
        ("cancelled", |r| r["outcome"] = json!("cancelled")),
        ("deadline", |r| r["outcome"] = json!("deadline")),
        ("flagged", |r| r["flagged"] = json!(true)),
    ];
    for (what, edit) in edits {
        let (case, mut receipt) = (Case::new(), nothing());
        edit(&mut receipt);
        case.ends("loki", "exit 1", Some(&receipt), false);
        case.stops(what, "1");
    }
}

#[test]
fn a_status_that_is_not_ordinary_stops_whatever_the_receipt_says() {
    for (end, status) in [
        ("exit 101", "101"),
        ("exit 137", "137"),
        ("exit 2", "2"),
        ("exit 143", "143"),
        ("kill -KILL $$", "137"),
        ("kill -TERM $$", "143"),
    ] {
        let nothing = receipt("loki", "failed", [0, 0, 0]);
        for receipt in [
            None,
            Some(passed("loki")),
            Some(failed("loki")),
            Some(nothing),
        ] {
            let case = Case::new();
            let report = receipt.as_ref().is_some_and(|r| r["outcome"] == "passed");
            case.ends("loki", end, receipt.as_ref(), report);
            case.stops(end, status);
        }
    }
}

#[test]
fn a_status_and_a_receipt_that_do_not_agree_stop() {
    let with = |outcome: &str| {
        let mut receipt = passed("loki");
        receipt["outcome"] = json!(outcome);
        receipt
    };
    for (status, receipt, report) in [
        ("0", None, true),
        ("1", None, false),
        ("0", Some(failed("loki")), true),
        ("1", Some(passed("loki")), true),
        ("1", Some(passed("loki")), false),
        ("1", Some(with("cancelled")), false),
        ("1", Some(with("deadline")), false),
        ("0", Some(with("cancelled")), true),
        // A report that is missing, or that should not be there.
        ("0", Some(passed("loki")), false),
        ("1", Some(failed("loki")), true),
    ] {
        let case = Case::new();
        case.ends("loki", &format!("exit {status}"), receipt.as_ref(), report);
        case.stops(&format!("{status} {receipt:?} {report}"), status);
    }
}

#[test]
fn a_receipt_that_shows_less_than_everything_stops() {
    let edits: [Edit; 22] = [
        ("another store", |r| r["store"] = json!("clickhouse")),
        ("version", |r| r["version"] = json!(2)),
        ("version of another type", |r| r["version"] = json!(true)),
        ("not closed", |r| r["closed"] = json!(false)),
        ("closed of another type", |r| r["closed"] = json!(1)),
        ("flagged", |r| r["flagged"] = json!(true)),
        ("flagged of another type", |r| r["flagged"] = json!(0)),
        ("descendants", |r| r["descendants"] = json!("unverified")),
        ("none started", |r| r["descendants"] = json!("none_started")),
        ("not reaped", |r| {
            r["children"]["store"]["reaped"] = json!(0);
            r["children"]["store"]["ended"] = json!([]);
        }),
        ("a tool not reaped", |r| {
            r["children"]["tool"]["started"] = json!(10)
        }),
        ("no status", |r| r["children"]["store"]["ended"] = json!([])),
        ("unknown status", |r| {
            r["children"]["store"]["ended"] = json!(["unknown"])
        }),
        ("a count of another type", |r| {
            r["children"]["store"]["started"] = json!(true)
        }),
        ("no observe", |r| *r = receipt("loki", "passed", [0, 1, 9])),
        ("no store", |r| *r = receipt("loki", "passed", [1, 0, 9])),
        ("eight tools", |r| *r = receipt("loki", "passed", [1, 1, 8])),
        ("28 tools", |r| *r = receipt("loki", "passed", [1, 1, 28])),
        ("another key", |r| r["more"] = json!(1)),
        ("a key less", |r| {
            r.as_object_mut().unwrap().remove("flagged");
        }),
        ("a kind less", |r| {
            r["children"].as_object_mut().unwrap().remove("tool");
        }),
        ("no object", |r| *r = json!([])),
    ];
    for (what, edit) in edits {
        let (case, mut receipt) = (Case::new(), passed("loki"));
        edit(&mut receipt);
        case.ends("loki", "exit 0", Some(&receipt), true);
        case.stops(what, "0");
    }
    let whole = passed("loki").to_string();
    let twice = whole.replacen('{', "{\"flagged\":false,", 1);
    for text in ["", "null", &whole[..whole.len() - 1], &twice] {
        let case = Case::new();
        case.write("loki.receipt", text);
        case.stops(text, "0");
    }
}

/// A receipt or report from before is no evidence, nor is a link to one.
#[test]
fn evidence_is_of_this_attempt() {
    for name in ["loki.cleanup.json", "loki.json"] {
        let case = Case::new();
        case.write(&format!("results/{name}"), passed("loki").to_string());
        let ran = case.run();
        assert!(ran.stores.is_empty(), "{}", ran.output);
        assert_eq!(ran.attempts, ["loki NOT RUN", "clickhouse NOT RUN"]);
        assert_eq!(ran.code, Some(1));
    }
    let case = Case::new();
    case.write("results/attempts.txt", "");
    let ran = case.run();
    assert!(ran.stores.is_empty() && ran.code == Some(1));
    let case = Case::new();
    let link = "rm \"$receipt\"; ln -s \"$case/loki.receipt\" \"$receipt\"; exit 0";
    case.ends("loki", link, Some(&passed("loki")), true);
    case.stops("a link", "0");
    // The second store's is there before it starts.
    let case = Case::new();
    let early = "cp \"$case/clickhouse.receipt\" \"${receipt%/*}/clickhouse.cleanup.json\"; exit 0";
    case.ends("loki", early, Some(&passed("loki")), true);
    let ran = case.run();
    assert_eq!(ran.stores, [LOKI], "{}", ran.output);
    assert_eq!(ran.attempts[3..], ["clickhouse NOT RUN"]);
    assert_eq!(ran.code, Some(1));
}

/// The script's own cancellation stops it also after an attempt that passed and is clean.
/// The shell signals its parent, which is the script and waits for it.
#[test]
fn a_cancelled_script_starts_no_other_store() {
    for shell in shells() {
        for signal in ["TERM", "INT"] {
            let mut case = Case::new();
            case.shell = shell;
            let end = format!("kill -{signal} $PPID; sleep 0.1; exit 0");
            case.ends("loki", &end, Some(&passed("loki")), true);
            let ran = case.run();
            assert_eq!(ran.stores, [LOKI], "{}", ran.output);
            let expected = [
                "loki exit 0",
                "loki cleanup confirmed",
                "clickhouse NOT RUN",
            ];
            assert_eq!(ran.attempts[1..], expected, "{signal}");
            assert_eq!(ran.code, Some(1), "{signal}");
        }
    }
}

#[test]
fn a_second_store_that_is_not_confirmed_fails() {
    let case = Case::new();
    case.ends("clickhouse", "exit 0", None, true);
    let ran = case.run();
    assert_eq!(ran.stores, [LOKI, CLICKHOUSE]);
    assert_eq!(ran.attempts[5..], ["clickhouse cleanup NOT CONFIRMED"]);
    assert_eq!(ran.code, Some(1));
    assert!(!ran.output.contains("agree"));
    // Both pass and are clean, and answered otherwise.
    let case = Case::new();
    let other = json!({"results": [2], "refusals": [], "relabelling_control": {},
        "observe_sha256": "0"});
    case.write("clickhouse.report", other.to_string());
    let ran = case.run();
    assert!(ran.output.contains("the stores differ in results"));
    assert_eq!(ran.code, Some(1));
}

#[test]
fn the_harness_runs_in_the_same_sandbox() {
    let script = fs::read_to_string(repository().join("scripts/bench-storage.sh")).unwrap();
    let launch = r#"    exec sh scripts/log-reads-gate.sh "$result_dir" \
        /usr/bin/sandbox-exec -p '(version 1)(allow default)(deny network-outbound (remote ip))(allow network-outbound (remote ip "localhost:*"))' \
        target/release/storage-bench
fi
"#;
    assert_eq!(script.matches(launch).count(), 1);
    assert_eq!(script.matches("sandbox-exec").count(), 1);
}
