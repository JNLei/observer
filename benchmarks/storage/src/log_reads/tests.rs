//! The private reader offline, over the in-memory adapter: the trial's own steps behind the
//! real `observe` app, then what only a store that misbehaves on purpose can show. Nothing
//! here is evidence about a real store.

use super::inventory::Stage;
use super::run::*;
use super::*;
use crate::contract::{Declarations, TraceId};
use crate::controls::{Broken, Fault};
use crate::memory::Memory;
use observer_observe::{
    ingest::{self, App},
    Config,
};
use opentelemetry_proto::tonic::common::v1::KeyValue;
use std::cell::RefCell;
use std::net::SocketAddr;
use std::os::unix::fs::symlink;
use std::os::unix::net::UnixListener as StdListener;
use tokio::{net::UnixStream, sync::Notify, task::LocalSet, time::sleep};

pub(super) const START: u64 = 1_800_000_000_000_000_001;
const MINUTE: u64 = 60_000_000_000;
const HOUR: u64 = 60 * MINUTE;

/// A trial directory that goes with the test.
pub(super) struct Scratch(pub(super) Root);

impl Scratch {
    pub(super) fn new() -> Self {
        Scratch(Root::create(&Self::path()).unwrap())
    }

    fn path() -> PathBuf {
        let name = observer_observe::authority::random_hex::<6>().unwrap();
        std::env::temp_dir().join(format!("obs-lr-{name}"))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(self.0.path());
    }
}

/// What the store does with a read.
#[derive(Clone, Copy)]
enum Mode {
    Up,
    Down,
    /// Nothing until `go` says so.
    Hang,
    /// Change the page on its way out.
    Alter(fn(&mut Page)),
}

/// The in-memory store with a switch, and a count of its reads.
struct Switch {
    inner: Memory,
    mode: Cell<Mode>,
    reads: Cell<usize>,
    go: Notify,
    /// The window and limit of the last read.
    asked: RefCell<Option<(Window, usize)>>,
}

impl Switch {
    fn new() -> &'static Self {
        Box::leak(Box::new(Switch {
            inner: Memory::default(),
            mode: Cell::new(Mode::Up),
            reads: Cell::new(0),
            go: Notify::new(),
            asked: RefCell::default(),
        }))
    }

    async fn pass(
        &self,
        window: Window,
        limit: usize,
        page: Result<Page, StoreError>,
    ) -> Result<Page, StoreError> {
        self.reads.set(self.reads.get() + 1);
        *self.asked.borrow_mut() = Some((window, limit));
        match self.mode.get() {
            Mode::Up => page,
            Mode::Down => Err(StoreError::Unavailable("down".into())),
            Mode::Hang => {
                self.go.notified().await;
                page
            }
            Mode::Alter(alter) => page.map(|mut page| {
                alter(&mut page);
                page
            }),
        }
    }
}

impl Adapter for Switch {
    fn declarations(&self) -> Declarations {
        self.inner.declarations()
    }

    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError> {
        self.inner.write(call, batch, rows).await
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let page = self.inner.time_range(call, signal, window, limit).await;
        self.pass(window, limit, page).await
    }

    async fn trace(
        &self,
        _: Call<'_>,
        _: Signal,
        _: TraceId,
        _: Window,
        _: usize,
    ) -> Result<Page, StoreError> {
        Err(StoreError::Invalid("the reader looks up no trace"))
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let page = self.inner.record(call, signal, id, window, limit).await;
        self.pass(window, limit, page).await
    }
}

/// `observe` in this process, as its own binary runs it, at the socket of `root`.
async fn observe(root: &Root, tasks: &mut JoinSet<()>) -> Operator {
    observe_at(root, tasks).await.0
}

pub(super) async fn observe_at(root: &Root, tasks: &mut JoinSet<()>) -> (Operator, SocketAddr) {
    let mut operator = Operator::provision(root).unwrap();
    let cfg = Config {
        log_read_socket: Some(root.socket()),
        ..Config::default()
    };
    let app = Arc::new(App::open(&root.authority(), cfg).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    operator.served_at(at);
    tasks.spawn(async move {
        let _ = ingest::serve(listener, app).await;
    });
    (operator, at)
}

/// Ask the reader itself, as `observe` does.
pub(super) async fn ask(root: &Root, path: &str, body: &str) -> (u16, Json) {
    ask_as(root, "POST", path, "application/json", body).await
}

async fn ask_as(root: &Root, method: &str, path: &str, media: &str, body: &str) -> (u16, Json) {
    let stream = UnixStream::connect(root.socket()).await.unwrap();
    let io = TokioIo::new(stream);
    let (mut sender, connection) = hyper::client::conn::http1::handshake(io).await.unwrap();
    let mut transport = JoinSet::new();
    transport.spawn(connection);
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header("host", "localhost")
        .header("content-type", media)
        .body(Full::new(Bytes::from(body.to_owned())))
        .unwrap();
    let reply = sender.send_request(request).await.unwrap();
    let status = reply.status().as_u16();
    let body = reply.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&body).unwrap())
}

pub(super) async fn range(root: &Root, from: u64, limit: usize) -> (u16, Json) {
    let body = json!({"tenant": ALPHA, "start_ns": from, "end_ns": from + HOUR, "limit": limit});
    ask(root, "/draft/v1/logs/range", &body.to_string()).await
}

async fn record(root: &Root, n: u64, time: u64) -> (u16, Json) {
    let body = json!({"tenant": ALPHA, "id": id(n), "time_ns": time});
    ask(root, "/draft/v1/logs/record", &body.to_string()).await
}

/// All that comes back for a sound request, which may be nothing.
async fn knock(root: &Root) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let body = json!({"tenant": ALPHA, "id": id(1), "time_ns": START}).to_string();
    let head = "POST /draft/v1/logs/record HTTP/1.1\r\nhost: x\r\ncontent-type: application/json";
    let request = format!("{head}\r\ncontent-length: {}\r\n\r\n{body}", body.len());
    let mut stream = UnixStream::connect(root.socket()).await.unwrap();
    let mut reply = String::new();
    // Either may fail where the other end has hung up.
    let _ = stream.write_all(request.as_bytes()).await;
    let _ = stream.read_to_string(&mut reply).await;
    reply
}

/// IDs, then whether logs were withheld, of an answer that succeeded.
fn told(answer: (u16, Json)) -> (Vec<String>, bool) {
    assert_eq!(answer.0, 200);
    assert_eq!(answer.1["truncated"], false);
    let rows = answer.1["rows"].as_array().unwrap().iter();
    let ids = rows.map(|r| r["id"].as_str().unwrap().to_owned()).collect();
    (ids, answer.1["withheld"] == true)
}

const NOTHING: (Vec<String>, bool) = (Vec::new(), false);
const WITHHELD: (Vec<String>, bool) = (Vec::new(), true);

fn batch(name: &str) -> BatchId {
    BatchId::new(name).unwrap()
}

async fn claim(store: &'static Switch) -> Claim<Switch> {
    let claim = Claim::new(store, START, vec![tenant(ALPHA), tenant(BRAVO)]).await;
    claim.expect("an empty store")
}

/// Write rows as they are, around the gate.
async fn put(store: &Switch, name: &str, rows: &[Row]) {
    let call = tenant(ALPHA);
    let written = store.write(Call::new(&call), &batch(name), rows).await;
    written.unwrap();
}

fn attributes(row: &mut Row) -> &mut Vec<KeyValue> {
    match &mut row.data {
        Data::Log(log) => &mut log.record.attributes,
        Data::Span(_) => unreachable!(),
    }
}

/// The trial's steps over the in-memory adapter, with `look` at its stages.
pub(super) async fn watched(
    root: &Root,
    operator: &Operator,
    look: impl AsyncFnMut(Stage) -> Result<()>,
) -> Json {
    let store = Switch::new();
    let stop = || {
        store.mode.set(Mode::Down);
        Ok(())
    };
    let report = trial(store, root, operator, START, stop, look).await;
    report.unwrap()
}

/// Everything that `bench-storage.sh --log-reads` does to a pinned store.
#[tokio::test]
async fn the_trial_holds_over_the_reference_adapter() {
    let steps = async {
        let (scratch, mut tasks) = (Scratch::new(), JoinSet::new());
        let operator = observe(&scratch.0, &mut tasks).await;
        let mut stages = Vec::new();
        let report = watched(&scratch.0, &operator, async |stage| {
            assert!(scratch.0.socket().exists(), "a reader is up at {stage:?}");
            stages.push(stage);
            Ok(())
        });
        let report = report.await;
        assert_eq!(stages, [Stage::Started, Stage::Finished, Stage::Stopped]);
        assert_eq!(report["results"].as_array().unwrap().len(), 8);
        assert_eq!(report["refusals"].as_array().unwrap().len(), 10);
        assert!(!scratch.0.socket().exists(), "the reader took it away");
    };
    LocalSet::new().run_until(steps).await;
}

/// A trial's directories are new and this user's alone, and so is the socket. A reader
/// starts in no other kind of directory and replaces nothing.
#[tokio::test]
async fn the_places_are_private_and_new() {
    let steps = async {
        let mode = |path: &Path| std::fs::symlink_metadata(path).unwrap().mode() & 0o777;
        let scratch = Scratch::new();
        let root = &scratch.0;
        assert_eq!(mode(root.path()), 0o700);
        assert_eq!(mode(root.socket().parent().unwrap()), 0o700);
        assert!(!root.store().exists() && !root.authority().exists());

        assert!(Root::create(root.path()).is_err(), "used");
        let link = Scratch::path();
        symlink(root.path(), &link).unwrap();
        assert!(Root::create(&link).is_err(), "link");
        std::fs::remove_file(&link).unwrap();
        symlink(Scratch::path(), &link).unwrap();
        assert!(Root::create(&link).is_err(), "dangling link");
        std::fs::remove_file(&link).unwrap();
        assert!(Root::create(Path::new("relative")).is_err());

        let store = Switch::new();
        let claim = claim(store).await;
        let start = || Service::start(claim.through(store), root);
        let directory = root.socket().parent().unwrap().to_owned();
        std::fs::set_permissions(&directory, PermissionsExt::from_mode(0o750)).unwrap();
        assert!(start().is_err(), "open directory");
        std::fs::set_permissions(&directory, PermissionsExt::from_mode(0o700)).unwrap();
        let real = root.path().join("real");
        let _listener = StdListener::bind(&real).unwrap();
        for taken in ["file", "link", "dangling"] {
            match taken {
                "file" => std::fs::write(root.socket(), "").unwrap(),
                "link" => symlink(&real, root.socket()).unwrap(),
                _ => symlink("nowhere", root.socket()).unwrap(),
            }
            assert!(start().is_err(), "{taken}");
            assert!(std::fs::symlink_metadata(root.socket()).is_ok(), "{taken}");
            std::fs::remove_file(root.socket()).unwrap();
        }
        let service = start().unwrap();
        assert_eq!(mode(&root.socket()), 0o600);
        assert!(start().is_err(), "a second one");
        assert_eq!(told(range(root, START, 1).await), NOTHING);

        // Connecting as another user takes root, so let this one be the wrong one.
        let me = service.reader.peer.get();
        service.reader.peer.set(me + 1);
        store.reads.set(0);
        assert_eq!(knock(root).await, "");
        assert_eq!(store.reads.get(), 0);
        service.reader.peer.set(me);
        assert!(knock(root).await.starts_with("HTTP/1.1 200"), "control");
        drop(service);
        assert!(!root.socket().exists());
    };
    LocalSet::new().run_until(steps).await;
}

/// Only what reads can find and judge gets into a store.
#[tokio::test]
async fn the_gate_lets_only_sound_logs_in() {
    let store = Switch::new();
    let claim = claim(store).await;
    let (alpha, end) = (tenant(ALPHA), START + EPOCH_NS);
    let good = log(ALPHA, 1, START, 9, "");
    let mut unstamped = good.clone();
    attributes(&mut unstamped).clear();
    let mut twice = good.clone();
    attributes(&mut twice).extend(attributes(&mut good.clone()).clone());
    let mut renamed = good.clone();
    renamed.id = RecordId::new(id(2)).unwrap();
    for (what, row) in [
        ("early", log(ALPHA, 1, START - 1, 9, "")),
        ("late", log(ALPHA, 1, end, 9, "")),
        ("no time at all", untimed(ALPHA, 1, 0, 9, "")),
        ("foreign", log(BRAVO, 1, START, 9, "")),
        ("large", log(ALPHA, 1, START, 9, &"x".repeat(RECORD_BYTES))),
        ("unstamped", unstamped),
        ("stamped twice", twice),
        ("another's ID", renamed),
    ] {
        // One bad log keeps its whole batch out.
        let rows = [good.clone(), row];
        let seeded = claim.seed(&alpha, &batch("bad"), &rows).await;
        assert!(seeded.is_err(), "{what}");
    }
    let (charlie, rows) = (tenant("charlie"), [log("charlie", 1, START, 9, "")]);
    let seeded = claim.seed(&charlie, &batch("c"), &rows).await;
    assert!(seeded.is_err(), "not claimed");
    let window = Window {
        start_ns: 0,
        end_ns: u64::MAX,
    };
    for tenant in [&alpha, &charlie] {
        let call = Call::new(tenant);
        let stored = store.inner.time_range(call, Signal::Logs, window, 9).await;
        assert_eq!(stored.unwrap(), Page::default());
    }
    let last = log(ALPHA, 3, end - 1, 9, "");
    claim
        .seed(&alpha, &batch("good"), &[good, last])
        .await
        .unwrap();
}

/// One reader's whole way for a store filled under it: what ALPHA's reader sees there.
async fn sees(root: &Root, operator: &Operator, store: Claim<Switch>, caller: &Caller) -> Seen {
    let service = Service::start(store, root).unwrap();
    let seen = operator.logs(caller, START, START, 100).await.unwrap().1;
    drop(service);
    seen
}

/// A restored authority knows a tenant by the name of a lost one. With a new root and a new
/// store it sees nothing of it. The control shows what the old store would tell it, and a
/// claim refuses that store.
#[tokio::test]
async fn every_authority_gets_a_store_of_its_own() {
    let steps = async {
        let (first, second) = (Scratch::new(), Scratch::new());
        let mut tasks = JoinSet::new();
        let old = Switch::new();
        let before = claim(old).await;
        let rows = [log(ALPHA, 1, START, 9, "")];
        before
            .seed(&tenant(ALPHA), &batch("b"), &rows)
            .await
            .unwrap();
        let operator = observe(&first.0, &mut tasks).await;
        let caller = operator.caller(ALPHA).await.unwrap();
        let one = Seen {
            logs: vec![(0, 9)],
            truncated: false,
            withheld: false,
        };
        let seen = sees(&first.0, &operator, before.through(old), &caller).await;
        assert_eq!(seen, one);

        let restored = observe(&second.0, &mut tasks).await;
        let caller = restored.caller(ALPHA).await.unwrap();
        let claimed = Claim::new(old, START, vec![tenant(ALPHA)]).await;
        assert!(claimed.is_err(), "the old store");
        let seen = sees(&second.0, &restored, before.through(old), &caller).await;
        assert_eq!(seen, one, "control: it is the claim that keeps them apart");
        let new = claim(Switch::new()).await;
        let seen = sees(&second.0, &restored, new, &caller).await;
        assert_eq!(seen.logs, []);
    };
    LocalSet::new().run_until(steps).await;
}

/// Every returned row is checked before any is used, whatever is wrong with it and wherever
/// it stands.
#[tokio::test]
async fn one_bad_row_refuses_the_whole_reply() {
    let steps = async {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let store = Switch::new();
        let claim = claim(store).await;
        let rows = [1, 2].map(|n| log(ALPHA, n, START + n, 9, ""));
        claim
            .seed(&tenant(ALPHA), &batch("b"), &rows)
            .await
            .unwrap();
        let service = Service::start(claim, root).unwrap();
        assert_eq!(told(range(root, START, 9).await).0, [id(1), id(2)]);
        assert_eq!(told(record(root, 1, START + 1).await).0, [id(1)]);

        // Each changes the last row, so that a check that stops early would miss it.
        let edits: [Edit; 7] = [
            ("no stamps", |p| edit(p, |a| a.clear()), Refusal::Unstamped),
            (
                "two tenants",
                |p| edit(p, |a| a.push(a[0].clone())),
                Refusal::Unstamped,
            ),
            (
                "no ID stamp",
                |p| edit(p, |a| a.truncate(1)),
                Refusal::Unstamped,
            ),
            (
                "another tenant",
                |p| {
                    edit(p, |a| {
                        a[0].value = attributes(&mut log(BRAVO, 1, 1, 1, ""))[0].value.clone()
                    })
                },
                Refusal::ForeignTenant,
            ),
            (
                "another ID",
                |p| p.rows.last_mut().unwrap().id = RecordId::new(id(8)).unwrap(),
                Refusal::Unstamped,
            ),
            (
                "another time",
                |p| p.rows.last_mut().unwrap().time_ns = START + EPOCH_NS,
                Refusal::Unasked,
            ),
            (
                "too many",
                |p| {
                    let last = p.rows.last().unwrap().clone();
                    p.rows.extend(vec![last; EPOCH_ROWS]);
                },
                Refusal::Unasked,
            ),
        ];
        for (what, edit, refusal) in edits {
            store.mode.set(Mode::Alter(edit));
            let answer = range(root, START, 9).await;
            assert_eq!(answer, (503, json!({})), "{what}");
            assert_eq!(service.refusal(), Some(refusal), "{what}");
            let answer = record(root, 1, START + 1).await;
            assert_eq!(answer, (503, json!({})), "{what}");
            assert_eq!(service.refusal(), Some(refusal), "{what}");
        }
        // A sound log, but not the one that was asked for.
        store.mode.set(Mode::Alter(|p| {
            let other = log(ALPHA, 2, START + 1, 9, "");
            (p.rows[0].id, p.rows[0].data) = (other.id, other.data);
        }));
        assert_eq!(record(root, 1, START + 1).await.0, 503);
        assert_eq!(service.refusal(), Some(Refusal::Unasked));
    };
    LocalSet::new().run_until(steps).await;
}

/// What is wrong, how a page gets that way, and why it is then refused.
type Edit = (&'static str, fn(&mut Page), Refusal);

/// Change the last row's attributes: its tenant, then its ID.
fn edit(page: &mut Page, edit: fn(&mut Vec<KeyValue>)) {
    if let Some(Data::Log(log)) = page.rows.last_mut().map(|row| &mut row.data) {
        edit(&mut log.record.attributes);
    }
}

/// An adapter that looks outside the window it was given is not trusted with the rest.
#[tokio::test]
async fn an_ignored_window_is_refused() {
    let steps = async {
        let scratch = Scratch::new();
        let store = Switch::new();
        let claim = claim(store).await;
        let rows = [log(ALPHA, 1, START, 9, "")];
        claim
            .seed(&tenant(ALPHA), &batch("b"), &rows)
            .await
            .unwrap();
        put(store, "outside", &[log(ALPHA, 1, START - HOUR, 9, "")]).await;
        let broken: &'static _ =
            Box::leak(Box::new(Broken::new(store, Fault::RecordIgnoresWindow)));
        let service = Service::start(claim.through(broken), &scratch.0).unwrap();
        assert_eq!(record(&scratch.0, 1, START).await.0, 503);
        assert_eq!(service.refusal(), Some(Refusal::Unasked));
    };
    LocalSet::new().run_until(steps).await;
}

/// A log is shown if it has one version in the whole epoch and an event time of its own.
#[tokio::test]
async fn ambiguous_logs_are_withheld() {
    let steps = async {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let store = Switch::new();
        let service = Service::start(claim(store).await, root).unwrap();
        let at = |minutes: u64| START + minutes * MINUTE;
        put(
            store,
            "a",
            &[log(ALPHA, 0, at(1), 9, ""), untimed(ALPHA, 1, at(2), 9, "")],
        )
        .await;
        // One version at each time, in windows that never meet.
        put(
            store,
            "b",
            &[log(ALPHA, 2, at(3), 9, ""), log(ALPHA, 2, at(170), 9, "")],
        )
        .await;
        // The same log with and without its event time.
        put(
            store,
            "c",
            &[log(ALPHA, 3, at(4), 9, ""), untimed(ALPHA, 3, at(4), 9, "")],
        )
        .await;
        put(
            store,
            "d",
            &[log(ALPHA, 4, at(5), 25, ""), log(ALPHA, 5, at(6), -1, "")],
        )
        .await;
        assert_eq!(told(range(root, START, 100).await), (vec![id(0)], true));
        assert_eq!(told(range(root, at(120), 100).await), WITHHELD);
        assert_eq!(told(range(root, at(60), 100).await), NOTHING);
        assert_eq!(told(record(root, 0, at(1)).await), (vec![id(0)], false));
        for (n, minutes) in [(1, 2), (2, 3), (2, 170), (3, 4), (4, 5), (5, 6)] {
            assert_eq!(told(record(root, n, at(minutes)).await), WITHHELD, "{n}");
        }
        assert_eq!(told(record(root, 0, at(2)).await), NOTHING, "moved");
        assert_eq!(told(record(root, 9, at(1)).await), NOTHING, "unknown");

        // A version that arrives later, also in another hour, ends what was shown before.
        put(store, "e", &[log(ALPHA, 0, at(150), 9, "")]).await;
        assert_eq!(told(range(root, START, 100).await), WITHHELD);
        assert_eq!(told(record(root, 0, at(1)).await), WITHHELD);

        // Repeats of one version are one log, until there are too many to be sure.
        put(store, "f", &[log(ALPHA, 6, at(61), 9, "")]).await;
        let repeat = |n: usize| -> fn(&mut Page) {
            match n {
                VERSIONS => |p| p.rows = vec![p.rows[0].clone(); VERSIONS],
                _ => |p| {
                    p.rows = vec![p.rows[0].clone(); VERSIONS];
                    p.truncated = true;
                },
            }
        };
        store.mode.set(Mode::Alter(repeat(VERSIONS)));
        assert_eq!(told(record(root, 6, at(61)).await), (vec![id(6)], false));
        store.mode.set(Mode::Alter(repeat(VERSIONS + 1)));
        assert_eq!(told(record(root, 6, at(61)).await), WITHHELD);
        assert_eq!(service.refusal(), None);
    };
    LocalSet::new().run_until(steps).await;
}

/// Each request costs at most two reads of known size, and a tenant with more logs than one
/// of them holds gets no answer at all.
#[tokio::test]
async fn reads_have_a_known_size() {
    let steps = async {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let store = Switch::new();
        let service = Service::start(claim(store).await, root).unwrap();
        let rows: Vec<Row> = (0..EPOCH_ROWS as u64)
            .map(|n| log(ALPHA, n, START + n, 24, ""))
            .collect();
        put(store, "full", &rows).await;
        store.reads.set(0);
        let (status, page) = range(root, START, LOGS).await;
        assert_eq!((status, page["truncated"] == true), (200, true));
        assert_eq!(page["rows"].as_array().unwrap().len(), LOGS);
        assert_eq!(store.reads.take(), 2);
        let (window, limit) = store.asked.take().unwrap();
        assert_eq!(window.end_ns - window.start_ns, EPOCH_NS);
        assert_eq!(limit, EPOCH_ROWS);
        // The longest reply there can be: every row at its longest.
        let row = json!({"tenant": "t".repeat(64), "id": format!("{}-{}", "a".repeat(32), u64::MAX),
            "time_ns": u64::MAX, "severity": 24, "version": "0".repeat(64)});
        assert!((LOGS + 1) * (row.to_string().len() + 1) < REPLY_BYTES);

        assert_eq!(record(root, 3, START + 3).await.0, 200);
        assert_eq!(store.reads.take(), 1);
        // Outside the epoch there is nothing to read, but a store that is down still shows.
        assert_eq!(told(range(root, 0, 1).await), NOTHING);
        assert_eq!(told(range(root, u64::MAX - HOUR, 1).await), NOTHING);
        assert_eq!(store.reads.take(), 2);
        store.mode.set(Mode::Down);
        assert_eq!(range(root, 0, 1).await.0, 503);
        assert_eq!(service.refusal(), Some(Refusal::Store));
        store.mode.set(Mode::Up);

        put(store, "over", &[log(ALPHA, 999, START + 999, 9, "")]).await;
        assert_eq!(range(root, START, 1).await, (503, json!({})));
        assert_eq!(service.refusal(), Some(Refusal::TooMany));
        assert_eq!(
            record(root, 3, START + 3).await.0,
            200,
            "one log is still found"
        );
    };
    LocalSet::new().run_until(steps).await;
}

/// Anything but the two requests within their limits, and any tenant that was not claimed,
/// is refused before the store is asked.
#[tokio::test]
async fn malformed_requests_reach_no_store() {
    let steps = async {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let store = Switch::new();
        let service = Service::start(claim(store).await, root).unwrap();
        store.reads.set(0);
        let good = json!({"tenant": ALPHA, "start_ns": START, "end_ns": START + 1, "limit": 1});
        let with = |key: &str, value: Json| {
            let mut body = good.clone();
            body[key] = value;
            body.to_string()
        };
        let (range, record) = ("/draft/v1/logs/range", "/draft/v1/logs/record");
        let text = good.to_string();
        for (path, body) in [
            (range, "{".into()),
            (range, with("limit", json!(0))),
            (range, with("limit", json!(LOGS + 1))),
            (range, with("end_ns", json!(START))),
            (range, with("end_ns", json!(START + HOUR + 1))),
            (range, with("query", json!("x"))),
            (range, with("tenant", Json::Null)),
            (range, format!("{text}{}", " ".repeat(REQUEST_BYTES))),
            (record, text.clone()),
            (
                record,
                json!({"tenant": ALPHA, "id": "a b", "time_ns": 1}).to_string(),
            ),
            ("/draft/v1/logs", text.clone()),
            ("/draft/v1/logs/range?tenant=bravo", text.clone()),
        ] {
            assert_eq!(ask(root, path, &body).await.0, 400, "{path} {body}");
            assert_eq!(service.refusal(), Some(Refusal::Request));
        }
        let json = "application/json";
        for (method, media) in [("GET", json), ("PUT", json), ("POST", "text/plain")] {
            let answer = ask_as(root, method, range, media, &text).await;
            assert_eq!(answer.0, 400, "{method} {media}");
        }
        service.refusal();
        for name in ["charlie", "Alpha", "", "alpha|bravo"] {
            let answer = ask(root, range, &with("tenant", json!(name))).await;
            assert_eq!(answer, (503, json!({})), "{name}");
            assert_eq!(service.refusal(), Some(Refusal::UnknownTenant));
        }
        assert_eq!(store.reads.get(), 0);
        assert_eq!(ask(root, range, &text).await.0, 200);
    };
    LocalSet::new().run_until(steps).await;
}

/// A lookup counts until the store is done with it, and not only as long as somebody waits:
/// neither a timeout nor a caller that hangs up makes room for more.
#[tokio::test]
async fn work_counts_until_the_store_is_done() {
    let steps = async {
        let scratch = Scratch::new();
        let root = &scratch.0;
        let store = Switch::new();
        let service = Service::start(claim(store).await, root).unwrap();
        let free = || service.reader.permits.available_permits();
        store.mode.set(Mode::Hang);
        store.reads.set(0);

        // Two callers that leave at once and two that wait as long as they are let.
        for _ in 0..2 {
            let gone = timeout(Duration::from_millis(100), range(root, START, 1)).await;
            assert!(gone.is_err());
        }
        assert_eq!(free(), READS - 2);
        let began = Instant::now();
        let late = tokio::join!(range(root, START, 1), record(root, 1, START));
        assert_eq!((late.0 .0, late.1 .0), (503, 503));
        assert_eq!(service.refusal(), Some(Refusal::Late));
        let took = began.elapsed();
        assert!(
            took >= ANSWER_TIME && took < Duration::from_secs(2),
            "{took:?}"
        );

        // All of them still count, so the next is refused at once and unasked.
        assert_eq!((free(), store.reads.get()), (0, READS));
        let began = Instant::now();
        assert_eq!(range(root, START, 1).await.0, 503);
        assert!(began.elapsed() < Duration::from_millis(500));
        assert_eq!(service.refusal(), Some(Refusal::Busy));
        assert_eq!(store.reads.get(), READS);

        // Once the store answers they end, and no late one starts its second read.
        store.mode.set(Mode::Up);
        store.go.notify_waiters();
        sleep(Duration::from_millis(50)).await;
        assert_eq!((free(), store.reads.get()), (READS, READS));
        assert_eq!(told(range(root, START, 1).await), NOTHING);
    };
    LocalSet::new().run_until(steps).await;
}
