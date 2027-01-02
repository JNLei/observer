//! The listener inventory over invented tool results, on any system, and then over real
//! sentinels, on macOS. Each invented case is the sound one with one thing changed, and
//! must fail for that.

use super::inventory::*;
use crate::children::Children;
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    os::unix::net::UnixListener,
    path::{Path, PathBuf},
    time::Duration,
};

const ROOT: &str = "/trial";
const TRIAL: u32 = 100;
const OBSERVE: u32 = 101;
const STORE: u32 = 102;
const USER: u32 = 501;

/// One open file, as the tool says it.
fn tcp(form: &str, device: u32, state: &str, name: &str) -> String {
    format!("f9|t{form}|d0x{device:x}|PTCP|n{name}|TST={state}|TQR=0|TQS=0|")
}

fn udp(form: &str, device: u32, name: &str) -> String {
    format!("f9|t{form}|d0x{device:x}|PUDP|n{name}|")
}

fn unix(device: u32, name: &str) -> String {
    format!("f9|tunix|d0x{device:x}|n{name}|")
}

/// Process, parent, user.
type Row = (u32, u32, u32);
type Spoil = Box<dyn Fn(&mut io::Result<Output>)>;

/// A Loki trial, all as it should be, until a test changes it.
struct Fake {
    processes: Vec<Row>,
    /// The same at the second look, if it differs.
    later: Option<Vec<Row>>,
    files: BTreeMap<u32, Vec<String>>,
    nodes: BTreeMap<PathBuf, u32>,
    /// Changes what the nth run of the tool gives.
    spoil: Option<(usize, Spoil)>,
    runs: usize,
}

impl Fake {
    fn new() -> Self {
        let common = ["fcwd|tDIR|n/|", "ftxt|tREG|n/bin/x|", "f0|tCHR|n/dev/null|"];
        let files = |sockets: &[String]| [&common.map(String::from)[..], sockets].concat();
        let trial = files(&[
            tcp("IPv4", 1, "LISTEN", "127.0.0.1:9001"),
            tcp("IPv6", 2, "LISTEN", "[::1]:9002"),
            udp("IPv4", 3, "127.0.0.1:9003"),
            udp("IPv6", 4, "[::1]:9004"),
            unix(5, "/trial/sentinel"),
            unix(6, "/trial/socket/logs"),
            unix(7, "/trial/store/relay"),
            // A connection through the relay: its client, the end it accepted, and its own
            // to the store.
            unix(8, "->0x9"),
            unix(9, "/trial/store/relay"),
            unix(10, "->0xb"),
            // What a runtime has for itself, and what is not bound.
            unix(12, "->0xd"),
            unix(13, "->0xc"),
            unix(14, "->(none)"),
            udp("IPv4", 15, "*:*"),
            tcp("IPv4", 16, "CLOSED", "*:*"),
            "f9|tKQUEUE|ncount=0, state=0xa|".into(),
            "f9|tPIPE|d0x77|n->0x78|".into(),
        ]);
        let observe = files(&[
            tcp("IPv4", 20, "LISTEN", "127.0.0.1:8001"),
            tcp("IPv4", 21, "ESTABLISHED", "127.0.0.1:8001->127.0.0.1:50000"),
        ]);
        let store = files(&[
            tcp("IPv4", 30, "LISTEN", "127.0.0.1:8002"),
            // One socket with two descriptors.
            tcp("IPv4", 30, "LISTEN", "127.0.0.1:8002"),
            unix(31, "/trial/store/loki-http:0"),
            unix(11, "/trial/store/loki-http:0"),
        ]);
        let nodes = [
            "sentinel",
            "socket/logs",
            "store/relay",
            "store/loki-http:0",
        ];
        Fake {
            processes: vec![
                (1, 0, 0),
                (TRIAL, 1, USER),
                (OBSERVE, TRIAL, USER),
                (STORE, TRIAL, USER),
                // Somebody else's, which is not looked into.
                (500, 1, USER),
            ],
            later: None,
            files: [(TRIAL, trial), (OBSERVE, observe), (STORE, store)].into(),
            nodes: nodes.map(|n| (Path::new(ROOT).join(n), USER)).into(),
            spoil: None,
            runs: 0,
        }
    }

    fn add(mut self, pid: u32, file: impl Into<String>) -> Self {
        self.files.entry(pid).or_default().push(file.into());
        self
    }

    /// Replace the only file of `pid` that contains `old`.
    fn change(mut self, pid: u32, old: &str, new: &str) -> Self {
        let files = self.files.get_mut(&pid).unwrap();
        let mut of = files.iter_mut().filter(|file| file.contains(old));
        let file = of.next().expect("the file to change");
        assert!(of.next().is_none(), "{old} is there twice");
        *file = file.replace(old, new);
        self
    }

    /// Take away every file of `pid` that contains `old`.
    fn remove(mut self, pid: u32, old: &str) -> Self {
        let files = self.files.get_mut(&pid).unwrap();
        let before = files.len();
        files.retain(|file| !file.contains(old));
        assert!(files.len() < before, "{old} is not there");
        self
    }

    fn spoil(mut self, run: usize, how: impl Fn(&mut io::Result<Output>) + 'static) -> Self {
        self.spoil = Some((run, Box::new(how)));
        self
    }

    /// A descendant of the store.
    fn child(mut self) -> Self {
        self.processes.push((103, STORE, USER));
        let files = ["fcwd|tDIR|n/|", "ftxt|tREG|n/bin/y|"];
        self.files.insert(103, files.map(String::from).into());
        self
    }
}

impl Host for Fake {
    fn lsof(&mut self, arguments: &[String]) -> io::Result<Output> {
        let run = self.runs;
        self.runs += 1;
        let tool = 900 + run as u32;
        let mut text = String::new();
        if arguments.contains(&"cwd".into()) {
            let later = self.later.as_ref().filter(|_| run > 0);
            let mut all = later.unwrap_or(&self.processes).clone();
            all.push((tool, TRIAL, USER));
            for (pid, parent, user) in all {
                text += &format!("p{pid}|R{parent}|u{user}|\nfcwd|\n");
            }
        } else {
            for pid in arguments[2].split(',') {
                let pid: u32 = pid.parse().unwrap();
                let (_, parent, user) = self.processes.iter().find(|p| p.0 == pid).unwrap();
                text += &format!("p{pid}|R{parent}|u{user}|\n");
                for file in self.files.get(&pid).into_iter().flatten() {
                    text += &format!("{file}\n");
                }
            }
        }
        let mut output = Ok(Output {
            pid: tool,
            success: true,
            stdout: text.replace('|', "\0").into_bytes(),
            stderr: Vec::new(),
        });
        if let Some((_, how)) = self.spoil.as_ref().filter(|(nth, _)| *nth == run) {
            how(&mut output);
        }
        output
    }

    fn nodes(&mut self, root: &Path) -> Result<BTreeMap<PathBuf, u32>, Fault> {
        assert_eq!(root, Path::new(ROOT));
        Ok(self.nodes.clone())
    }
}

fn manifest() -> Manifest {
    let at = |name: &str| Path::new(ROOT).join(name);
    let tcp = |port: u16| std::net::SocketAddr::from(([127, 0, 0, 1], port));
    Manifest {
        root: ROOT.into(),
        uid: USER,
        owners: vec![
            Owner::new(
                Role::Trial,
                TRIAL,
                &[],
                &[at("socket/logs"), at("store/relay")],
            ),
            Owner::new(Role::Observe, OBSERVE, &[tcp(8001)], &[]),
            Owner::new(Role::Store, STORE, &[tcp(8002)], &[at("store/loki-http:0")]),
        ],
        stale: Vec::new(),
        gone: BTreeSet::new(),
    }
}

fn sentinels() -> Vec<Endpoint> {
    [
        (Kind::Tcp4, "127.0.0.1:9001"),
        (Kind::Tcp6, "[::1]:9002"),
        (Kind::Udp4, "127.0.0.1:9003"),
        (Kind::Udp6, "[::1]:9004"),
        (Kind::Unix, "/trial/sentinel"),
    ]
    .map(|(kind, address)| Endpoint {
        pid: TRIAL,
        kind,
        address: address.into(),
    })
    .into()
}

fn judge(mut fake: Fake) -> Result<Inventory, Fault> {
    collect(&mut fake, &manifest(), &sentinels())
}

/// The case fails, and for the reason it was made for.
macro_rules! refused {
    ($case:expr, $fault:pat) => {{
        let fault = $case.expect_err(stringify!($fault));
        assert!(matches!(fault, $fault), "{fault:?}");
    }};
}

#[test]
fn the_expected_listeners_pass() {
    let found = judge(Fake::new()).unwrap();
    assert_eq!(found.unchanged(&judge(Fake::new()).unwrap()), Ok(()));
    // A descendant that listens on nothing is fine, but it is one more process.
    let more = judge(Fake::new().child()).unwrap();
    refused!(more.unchanged(&found), Fault::Drift(_));
}

/// No run of the tool may fail, say nothing, or complain, whichever it is.
#[test]
fn a_tool_that_fails_is_no_empty_inventory() {
    let ways: [fn(&mut io::Result<Output>); 5] = [
        |o| *o = Err(io::ErrorKind::NotFound.into()),
        |o| o.as_mut().unwrap().success = false,
        // What it also does when it just finds nothing.
        |o| {
            let o = o.as_mut().unwrap();
            (o.success, o.stdout) = (false, Vec::new());
        },
        |o| o.as_mut().unwrap().stdout.clear(),
        |o| o.as_mut().unwrap().stderr = b"lsof: WARNING".into(),
    ];
    for run in 0..3 {
        for how in ways {
            refused!(judge(Fake::new().spoil(run, how)), Fault::Tool(_));
        }
    }
}

#[test]
fn output_that_cannot_be_read_is_refused() {
    let ways: [fn(&mut Vec<u8>); 7] = [
        |text| text.truncate(text.len() - 1),
        |text| text.truncate(text.len() - 4),
        |text| text.push(b'\n'),
        |text| text.extend(b"garbage\0\n"),
        |text| text.extend(b"\xff\0\n"),
        // A process twice, and one without its parent.
        |text| text.extend(b"p100\0R1\0u501\0\n"),
        |text| text.extend(b"p7\0u501\0\n"),
    ];
    for run in 0..3 {
        for how in ways {
            let fake = Fake::new().spoil(run, move |o| how(&mut o.as_mut().unwrap().stdout));
            refused!(judge(fake), Fault::Malformed(_));
        }
    }
}

/// An open file that is not understood is never passed over.
#[test]
fn a_file_that_cannot_be_judged_is_refused() {
    for file in [
        "f9|",
        "f9|n/some/file|",
        "ferr|tREG|nFD info error|",
        "fNOFD|tREG|n/|",
        "f9|tunknown|n|",
        "f9|tsystm|d0x1|n[ctl com.apple.netsrc id 6 unit 1]|",
        "f9|tvsock|d0x1|n|",
        "f9|tsock|d0x1|nno more information|",
        "f9|tunix|d0x1|",
        "f9|tunix|d0x1|n|",
        "f9|tunix|d0x1|n->somewhere|",
        "f9|tunix|n/trial/socket/logs|",
        "f9|tIPv4|d0x1|PICMP|n*:*|",
        "f9|tIPv4|d0x1|n127.0.0.1:1|TST=LISTEN|",
        "f9|tIPv4|d0x1|PTCP|n127.0.0.1:1|",
        "f9|tIPv4|d0x1|PTCP|n127.0.0.1:1|TST=LISTEN|TST=CLOSED|",
        "f9|tIPv4|d0x1|PTCP|TST=LISTEN|",
        "f9|tIPv4|d0x1|PTCP|n*:*|TST=LISTEN|",
        "f9|tIPv4|d0x1|PTCP|n127.0.0.1|TST=LISTEN|",
        "f9|tIPv4|d0x1|PTCP|n127.0.0.1:http|TST=LISTEN|",
        "f9|tIPv4|d0x1|PTCP|n127.0.0.1:0|TST=LISTEN|",
        "f9|tIPv4|PTCP|n127.0.0.1:8001|TST=LISTEN|",
        "f9|tREG|tREG|n/|",
    ] {
        for pid in [TRIAL, OBSERVE, STORE] {
            let case = judge(Fake::new().add(pid, file));
            assert!(matches!(case, Err(Fault::Malformed(_))), "{file}: {case:?}");
        }
    }
    // The same socket cannot be at two places.
    let twice = tcp("IPv4", 20, "LISTEN", "127.0.0.1:8003");
    refused!(judge(Fake::new().add(OBSERVE, twice)), Fault::Malformed(_));
}

/// A refused record is described by numbers and listed words, never by what it holds. The
/// bracketed names are invented after `lsof`'s upstream source. `systm` stays refused.
#[test]
fn a_refused_record_is_described_and_still_refused() {
    let secret = "SECRET-token-9f2c";
    let long = "s".repeat(100_000);
    let judged = "a file of a type that is not judged";
    let cases: Vec<(String, &str, String)> = vec![
        (
            "f9|tsystm|d0x1|n[ctl com.apple.netsrc id 6 unit 1]|".into(),
            judged,
            "fd=9 type=systm protocol=- name=control(id=6 unit=1 bytes=34)".into(),
        ),
        // A name that looks like one of Apple's is no more to be repeated.
        (
            format!("f9|tsystm|n[ctl com.apple.{secret} id 6 unit 1]|"),
            judged,
            "fd=9 type=systm protocol=- name=control(id=6 unit=1 bytes=45)".into(),
        ),
        (
            "f12|tsystm|".into(),
            judged,
            "fd=12 type=systm protocol=- name=-".into(),
        ),
        (
            format!("f9|tsystm|n[ctl {secret} id 6 unit 1]|"),
            judged,
            "fd=9 type=systm protocol=- name=control(id=6 unit=1 bytes=35)".into(),
        ),
        (
            format!("f9|tsystm|n[ctl com.apple.x id 6 unit 1 {secret}]|"),
            judged,
            "fd=9 type=systm protocol=- name=control(bytes=47)".into(),
        ),
        (
            format!("f9|tsystm|n[evt {secret}]|"),
            judged,
            "fd=9 type=systm protocol=- name=event(bytes=23)".into(),
        ),
        (
            format!("f9|tsystm|P{secret}|n/Users/{secret}|"),
            judged,
            "fd=9 type=systm protocol=other name=path(bytes=24)".into(),
        ),
        (
            format!("f9|t{long}|n{long}|"),
            judged,
            "fd=9 type=other protocol=- name=other(bytes=1024+)".into(),
        ),
        (
            format!("f{secret}|tREG|n|"),
            "an unknown descriptor",
            "fd=other type=REG protocol=- name=empty(bytes=0)".into(),
        ),
        (
            format!("f9|n{secret}|"),
            "a file without a type",
            "fd=9 type=- protocol=- name=other(bytes=17)".into(),
        ),
        (
            "ferr|tREG|nFD info error|".into(),
            "an unknown descriptor",
            "fd=err type=REG protocol=- name=other(bytes=13)".into(),
        ),
        (
            format!("f9|tunix|d0x1|n->{secret}|"),
            "a Unix socket's peer",
            "fd=9 type=unix protocol=- name=peer(bytes=19)".into(),
        ),
        (
            "f9|tunix|n/trial/socket/logs|".into(),
            "a socket without an identity",
            "fd=9 type=unix protocol=- name=path(bytes=18)".into(),
        ),
    ];
    for (file, what, record) in cases {
        for (pid, role) in [(TRIAL, "trial"), (OBSERVE, "observe"), (STORE, "store")] {
            let fault = judge(Fake::new().add(pid, file.clone())).expect_err("refused");
            let Fault::Malformed(said) = fault else {
                panic!("{fault:?}");
            };
            assert!(!said.contains(secret) && said.len() < 256, "{said}");
            let expected = format!("{what}; role={role} descendant=false pid={pid} {record}");
            assert_eq!(said, expected);
        }
    }
    // A descendant bears its owner's role and its own number.
    let fake = Fake::new().child().add(103, "f9|tsystm|");
    let said =
        format!("{judged}; role=store descendant=true pid=103 fd=9 type=systm protocol=- name=-");
    assert_eq!(judge(fake).expect_err("refused"), Fault::Malformed(said));
}

/// No sockets is a finding only for a process whose other files were read.
#[test]
fn no_sockets_is_told_from_not_looking() {
    let quiet = |pid| {
        let mut manifest = manifest();
        let owner = manifest.owners.iter_mut().find(|o| o.pid == pid).unwrap();
        *owner = Owner::new(owner.role, pid, &[], &[]);
        manifest
    };
    let silent = || Fake::new().remove(OBSERVE, "|tIPv4|");
    refused!(judge(silent()), Fault::Missing(_));
    let none = collect(&mut silent(), &quiet(OBSERVE), &sentinels());
    assert!(none.is_ok(), "{none:?}");
    for shown in ["fcwd", "ftxt"] {
        let mut unread = silent().remove(OBSERVE, shown);
        let case = collect(&mut unread, &quiet(OBSERVE), &sentinels());
        refused!(case, Fault::Malformed(_));
    }
    // Nothing at all about one that was asked for.
    let gone = Fake::new().spoil(1, |o| {
        let text = &mut o.as_mut().unwrap().stdout;
        let end = text.windows(5).position(|w| w == b"p101\0").unwrap();
        text.truncate(end);
    });
    refused!(judge(gone), Fault::Malformed(_));
}

#[test]
fn a_blind_tool_is_noticed_for_every_kind() {
    for (kind, name) in [
        (Kind::Tcp4, "127.0.0.1:9001"),
        (Kind::Tcp6, "[::1]:9002"),
        (Kind::Udp4, "127.0.0.1:9003"),
        (Kind::Udp6, "[::1]:9004"),
        (Kind::Unix, "/trial/sentinel"),
    ] {
        let case = judge(Fake::new().remove(TRIAL, name));
        assert_eq!(case, Err(Fault::Blind(kind)));
        // Nor is it enough that another process has it.
        let file = Fake::new().files[&TRIAL]
            .iter()
            .find(|file| file.contains(name))
            .cloned();
        let case = judge(Fake::new().remove(TRIAL, name).add(STORE, file.unwrap()));
        assert_eq!(case, Err(Fault::Blind(kind)));
        // Or to open none.
        let open: Vec<_> = sentinels().into_iter().filter(|s| s.kind != kind).collect();
        let case = collect(&mut Fake::new(), &manifest(), &open);
        refused!(case, Fault::Manifest(_));
    }
    // The list of processes must show the tool itself, as a child of the trial.
    for run in [0, 2] {
        let hidden = Fake::new().spoil(run, |o| o.as_mut().unwrap().pid = 899);
        refused!(judge(hidden), Fault::Process(_));
        let elsewhere = Fake::new().spoil(run, |o| o.as_mut().unwrap().pid = 500);
        refused!(judge(elsewhere), Fault::Process(_));
    }
}

#[test]
fn an_endpoint_that_is_not_expected_is_refused() {
    for pid in [TRIAL, OBSERVE, STORE] {
        for file in [
            tcp("IPv4", 99, "LISTEN", "*:8001"),
            tcp("IPv4", 99, "LISTEN", "0.0.0.0:8001"),
            tcp("IPv4", 99, "LISTEN", "192.168.0.2:8001"),
            tcp("IPv4", 99, "LISTEN", "127.0.0.2:8001"),
            tcp("IPv6", 99, "LISTEN", "[::1]:8001"),
            tcp("IPv6", 99, "LISTEN", "127.0.0.1:8001"),
            tcp("IPv6", 99, "LISTEN", "*:8001"),
            udp("IPv4", 99, "*:5353"),
            udp("IPv6", 99, "[::1]:5353"),
            unix(99, "/elsewhere/logs"),
            unix(99, "/trial"),
            unix(99, "/trial/../elsewhere"),
            unix(99, "/trialsocket"),
            unix(99, "socket/logs"),
            unix(99, r"/trial/socket/logs\n"),
        ] {
            refused!(judge(Fake::new().add(pid, file)), Fault::Address(_));
        }
        for file in [
            tcp("IPv4", 99, "LISTEN", "127.0.0.1:8009"),
            udp("IPv4", 99, "127.0.0.1:8001"),
            // Connected, but it holds its port.
            udp("IPv4", 99, "127.0.0.1:8009->127.0.0.1:53"),
            unix(99, "/trial/other"),
        ] {
            refused!(judge(Fake::new().add(pid, file)), Fault::Extra(_));
        }
    }
    // Another owner's endpoint, and a second socket at one's own.
    let taken = tcp("IPv4", 99, "LISTEN", "127.0.0.1:8002");
    refused!(
        judge(Fake::new().add(OBSERVE, taken.clone())),
        Fault::Extra(_)
    );
    refused!(judge(Fake::new().add(STORE, taken)), Fault::Extra(_));
    // A second sentinel where there is one.
    let twin = tcp("IPv4", 99, "LISTEN", "127.0.0.1:9001");
    refused!(judge(Fake::new().add(TRIAL, twin)), Fault::Extra(_));
    // Even what would be allowed, in a process that nobody declared.
    for file in [
        tcp("IPv4", 99, "LISTEN", "127.0.0.1:8002"),
        unix(99, "/trial/store/relay"),
        udp("IPv4", 99, "127.0.0.1:53"),
    ] {
        refused!(judge(Fake::new().child().add(103, file)), Fault::Owner(_));
    }
}

#[test]
fn a_missing_endpoint_is_refused() {
    for (pid, name) in [
        (OBSERVE, "LISTEN"),
        (STORE, "127.0.0.1:8002"),
        (TRIAL, "/trial/socket/logs"),
    ] {
        refused!(judge(Fake::new().remove(pid, name)), Fault::Missing(_));
    }
    // The relay, also where what it accepted is still there.
    refused!(
        judge(Fake::new().remove(TRIAL, "0x7|")),
        Fault::Unsettled(_)
    );
    let none = Fake::new()
        .remove(TRIAL, "/store/relay")
        .remove(TRIAL, "->0x9");
    refused!(judge(none), Fault::Missing(_));
}

/// What may be a connection on its way out is not accepted, only looked at again.
#[test]
fn what_cannot_be_told_from_a_listener_is_refused() {
    // The client of the relay has gone, so nothing says that the other end was accepted.
    refused!(
        judge(Fake::new().remove(TRIAL, "->0x9")),
        Fault::Unsettled(_)
    );
    let bound = tcp("IPv4", 99, "CLOSED", "127.0.0.1:8009");
    refused!(judge(Fake::new().add(OBSERVE, bound)), Fault::Unsettled(_));
    let odd = tcp("IPv4", 99, "ESTABLISHED", "127.0.0.1:8009");
    refused!(judge(Fake::new().add(OBSERVE, odd)), Fault::Unsettled(_));
    // Bound, and connected to, but without a listener there.
    let datagram = Fake::new()
        .add(STORE, unix(99, "/trial/x"))
        .add(STORE, unix(98, "->0x63"));
    refused!(judge(datagram), Fault::Unsettled(_));
}

#[test]
fn a_process_that_is_not_as_declared_is_refused() {
    let with = |edit: fn(&mut Vec<Row>)| {
        let mut fake = Fake::new();
        edit(&mut fake.processes);
        fake
    };
    for edit in [
        (|p: &mut Vec<Row>| p.retain(|p| p.0 != OBSERVE)) as fn(&mut Vec<Row>),
        |p| p.retain(|p| p.0 != STORE),
        |p| p.retain(|p| p.0 != TRIAL),
        // The number is somebody else's now.
        |p| p[3].1 = 1,
        |p| p[3].1 = OBSERVE,
        |p| p[3].2 = 0,
        |p| p.push((103, STORE, 0)),
    ] {
        refused!(judge(with(edit)), Fault::Process(_));
    }
    // One that comes, goes or changes while this looks.
    for edit in [(|p| p.push((103, STORE, USER))) as fn(&mut Vec<Row>), |p| {
        p.push((103, TRIAL, USER))
    }] {
        let mut fake = Fake::new();
        let mut later = fake.processes.clone();
        edit(&mut later);
        fake.later = Some(later);
        refused!(judge(fake), Fault::Drift(_));
    }
    let mut fake = Fake::new().child();
    fake.later = Some(Fake::new().processes);
    refused!(judge(fake), Fault::Drift(_));
    let other = Fake::new().spoil(1, |o| {
        let text = &mut o.as_mut().unwrap().stdout;
        let said = String::from_utf8(text.clone()).unwrap();
        *text = said.replace("p102\0R100\0", "p102\0R1\0").into_bytes();
    });
    refused!(judge(other), Fault::Drift(_));
}

#[test]
fn the_socket_files_are_the_expected_ones() {
    let extra = |path: &str| {
        let mut fake = Fake::new();
        fake.nodes.insert(path.into(), USER);
        fake
    };
    refused!(judge(extra("/trial/store/other")), Fault::Node(_));
    for path in [
        "sentinel",
        "socket/logs",
        "store/relay",
        "store/loki-http:0",
    ] {
        let path = Path::new(ROOT).join(path);
        let mut fake = Fake::new();
        fake.nodes.remove(&path);
        refused!(judge(fake), Fault::Node(_));
        let mut fake = Fake::new();
        fake.nodes.insert(path, USER + 1);
        refused!(judge(fake), Fault::Node(_));
    }
}

/// After the store was killed: its process is gone and its socket's file is not.
#[test]
fn a_stopped_store_is_gone() {
    let mut stopped = manifest();
    stopped.owners.pop();
    stopped.stale = vec![Path::new(ROOT).join("store/loki-http:0")];
    stopped.gone = [STORE, 103].into();
    let without = || {
        let mut fake = Fake::new().remove(TRIAL, "->0xb");
        fake.processes.retain(|p| p.0 != STORE);
        fake
    };
    let judge = |mut fake: Fake, manifest: &Manifest| collect(&mut fake, manifest, &sentinels());
    assert!(judge(without(), &stopped).is_ok());
    refused!(judge(Fake::new(), &stopped), Fault::Process(_));
    // A descendant that outlived it, and has another parent now.
    let mut orphan = without();
    orphan.processes.push((103, 1, USER));
    refused!(judge(orphan, &stopped), Fault::Process(_));
    let mut clean = without();
    clean.nodes.remove(&stopped.stale[0]);
    refused!(judge(clean, &stopped), Fault::Node(_));
}

/// What a failed step leaves to look at: processes, and no listener.
#[test]
fn only_a_whole_look_shows_that_nothing_is_left() {
    let family = store_family(&mut Fake::new().child(), &manifest());
    assert_eq!(family.unwrap(), [STORE, 103].into());
    let mut dead = Fake::new();
    dead.processes.retain(|p| p.0 != STORE);
    refused!(store_family(&mut dead, &manifest()), Fault::Process(_));

    let mut ended = manifest();
    ended.owners.pop();
    ended.gone = [STORE, 103].into();
    let without = || {
        let mut fake = Fake::new();
        fake.processes.retain(|p| p.0 != STORE);
        fake
    };
    assert_eq!(nothing_left(&mut without(), &ended), Ok(()));
    let with = |process| {
        let mut fake = without();
        fake.processes.push(process);
        nothing_left(&mut fake, &ended)
    };
    // The store; a descendant of it, with another parent now; children nobody declared.
    refused!(with((STORE, TRIAL, USER)), Fault::Process(_));
    refused!(with((103, 1, USER)), Fault::Process(_));
    refused!(with((104, OBSERVE, USER)), Fault::Process(_));
    refused!(with((104, TRIAL, USER)), Fault::Process(_));
    let mut fake = without();
    fake.processes.retain(|p| p.0 != OBSERVE);
    refused!(nothing_left(&mut fake, &ended), Fault::Process(_));
    // A tool that fails, or that hears of nothing to look for, shows nothing.
    let mut fails = without().spoil(0, |o| o.as_mut().unwrap().success = false);
    refused!(nothing_left(&mut fails, &ended), Fault::Tool(_));
    let mut late = without().spoil(0, |o| *o = Err(io::ErrorKind::TimedOut.into()));
    refused!(nothing_left(&mut late, &ended), Fault::Tool(_));
    ended.gone.clear();
    refused!(nothing_left(&mut without(), &ended), Fault::Manifest(_));
}

#[test]
fn a_change_between_inventories_is_refused() {
    let before = judge(Fake::new()).unwrap();
    // Another process in the same role, with the same endpoints.
    let mut fake = Fake::new();
    fake.processes[2].0 = 201;
    let files = fake.files.remove(&OBSERVE).unwrap();
    fake.files.insert(201, files);
    let mut other = manifest();
    other.owners[1].pid = 201;
    let after = collect(&mut fake, &other, &sentinels()).unwrap();
    refused!(after.unchanged(&before), Fault::Drift(_));
    // The same processes elsewhere.
    let mut fake = Fake::new().change(OBSERVE, "LISTEN", "LISTEN");
    fake = fake.change(
        OBSERVE,
        "n127.0.0.1:8001|TST=LISTEN",
        "n127.0.0.1:8005|TST=LISTEN",
    );
    let mut other = manifest();
    let at = vec!["127.0.0.1:8005".to_owned()];
    other.owners[1].endpoints.insert(Kind::Tcp4, at);
    let after = collect(&mut fake, &other, &sentinels()).unwrap();
    refused!(after.unchanged(&before), Fault::Drift(_));
}

/// The manifest must name every kind, and can allow nothing beyond the trial.
#[test]
fn a_manifest_that_allows_too_much_is_refused() {
    let edits: [fn(&mut Manifest); 16] = [
        |m| m.root = "trial".into(),
        |m| m.owners.clear(),
        |m| m.owners.swap(0, 1),
        |m| m.owners[1].pid = STORE,
        |m| m.owners[1].role = Role::Store,
        |m| {
            m.owners[1].endpoints.remove(&Kind::Udp4);
        },
        |m| add(m, Kind::Tcp4, "0.0.0.0:8001"),
        |m| add(m, Kind::Tcp4, "127.0.0.1:0"),
        |m| add(m, Kind::Tcp4, "127.0.0.1:8002"),
        |m| add(m, Kind::Tcp6, "[::1]:8001"),
        |m| add(m, Kind::Udp6, "[::1]:8001"),
        |m| add(m, Kind::Unix, "/elsewhere/logs"),
        |m| add(m, Kind::Unix, "/trial/../elsewhere"),
        |m| add(m, Kind::Unix, "/trial/caf\u{e9}"),
        |m| m.stale.push("/trial/store/relay".into()),
        |m| m.gone = [STORE].into(),
    ];
    fn add(manifest: &mut Manifest, kind: Kind, address: &str) {
        let of = manifest.owners[1].endpoints.get_mut(&kind).unwrap();
        of.push(address.into());
    }
    for (n, edit) in edits.iter().enumerate() {
        let mut manifest = manifest();
        edit(&mut manifest);
        let case = collect(&mut Fake::new(), &manifest, &sentinels());
        assert!(matches!(case, Err(Fault::Manifest(_))), "{n}: {case:?}");
    }
}

/// A new directory that goes with the test.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let name = observer_observe::authority::random_hex::<6>().unwrap();
        let path = std::env::temp_dir().join(format!("obs-li-{name}"));
        std::fs::create_dir(&path).unwrap();
        Scratch(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn a_tool_runs_within_limits() {
    let run = |tool: &str, arguments: &[&str], time| {
        let arguments: Vec<String> = arguments.iter().map(|a| a.to_string()).collect();
        let time = Duration::from_millis(time);
        run_tool(Path::new(tool), &arguments, time, &Children::default())
    };
    let kind = |result: io::Result<Output>| result.unwrap_err().kind();
    assert_eq!(
        kind(run("/no/such/tool", &[], 5000)),
        io::ErrorKind::NotFound
    );
    assert_eq!(
        kind(run("/bin/sleep", &["30"], 50)),
        io::ErrorKind::TimedOut
    );
    let said = run("/bin/sh", &["-c", "echo out; echo err >&2; exit 1"], 5000).unwrap();
    assert!(!said.success);
    assert_eq!(
        (&said.stdout[..], &said.stderr[..]),
        (&b"out\n"[..], &b"err\n"[..])
    );
    let endless = run(
        "/bin/sh",
        &["-c", "while :; do echo 0123456789; done"],
        60_000,
    );
    assert!(endless.is_err());
}

#[test]
fn socket_files_are_found_and_links_are_not_followed() {
    let (root, outside) = (Scratch::new(), Scratch::new());
    std::fs::create_dir_all(root.0.join("a/b")).unwrap();
    std::fs::write(root.0.join("a/file"), "").unwrap();
    let _outside = UnixListener::bind(outside.0.join("s")).unwrap();
    std::os::unix::fs::symlink(&outside.0, root.0.join("a/link")).unwrap();
    std::os::unix::fs::symlink(outside.0.join("s"), root.0.join("s")).unwrap();
    assert!(socket_files(&root.0).unwrap().is_empty());
    let inside = root.0.join("a/b/s");
    drop(UnixListener::bind(&inside).unwrap());
    // The file stays when its socket closes.
    let found: Vec<_> = socket_files(&root.0).unwrap().into_keys().collect();
    assert_eq!(found, [inside]);
    refused!(socket_files(&root.0.join("none")), Fault::Node(_));
}

/// Where there is no `lsof` of macOS, there is no inventory either.
#[cfg(not(target_os = "macos"))]
#[test]
fn elsewhere_there_is_no_inventory() {
    let root = Scratch::new();
    let pid = std::process::id();
    let owners = vec![Owner::new(Role::Trial, pid, &[], &[])];
    let mut watch = Watch::new(&root.0, owners, Vec::new(), &Children::default()).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build();
    let look = runtime.unwrap().block_on(watch.check(Stage::Started));
    let fault = look.unwrap_err().downcast::<Fault>().unwrap();
    refused!(Err::<(), _>(fault), Fault::Tool(_));
}

/// Real sockets, real `lsof`. Each test here runs its steps in a process of its own,
/// because it takes an inventory of itself, and the other tests listen too.
#[cfg(target_os = "macos")]
mod real {
    use super::*;
    use crate::log_reads::{run::settle, tests, Root};
    use std::{
        io::{BufRead, BufReader},
        net::{SocketAddr, TcpListener, UdpSocket},
        process::{Child, Command, Stdio},
    };

    const ALONE: &str = "OBS_INVENTORY_ALONE";

    /// This test again, in a new process. `None` in that process.
    fn alone(test: &str) -> Option<()> {
        if std::env::var_os(ALONE).is_some() {
            return None;
        }
        let name = format!("log_reads::inventory_tests::real::{test}");
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", &name, "--nocapture", "--test-threads=1"])
            .env(ALONE, "1")
            .stdin(Stdio::null())
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        let passed = output.status.success() && text.contains("1 passed");
        let errors = String::from_utf8_lossy(&output.stderr);
        assert!(passed, "{text}\n{errors}");
        Some(())
    }

    /// A child that listens where it says, until it is dropped.
    struct Listening(Child, SocketAddr);

    impl Listening {
        fn start() -> Self {
            let script = "import socket,sys\ns=socket.socket()\ns.bind(('127.0.0.1',0))\n\
                          s.listen()\nprint('%s:%d'%s.getsockname(),flush=True)\n\
                          sys.stdin.read()";
            let mut child = Command::new("/usr/bin/python3")
                .args(["-I", "-c", script])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut line = String::new();
            let stdout = child.stdout.take().unwrap();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            Listening(child, line.trim().parse().unwrap())
        }
    }

    impl Drop for Listening {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    async fn take(manifest: &Manifest) -> Result<Inventory, Fault> {
        super::take(manifest, &Children::default()).await
    }

    fn within(root: &Path, owners: Vec<Owner>) -> Manifest {
        Manifest {
            root: root.to_owned(),
            uid: std::os::unix::fs::MetadataExt::uid(&std::fs::metadata(root).unwrap()),
            owners,
            stale: Vec::new(),
            gone: BTreeSet::new(),
        }
    }

    #[tokio::test]
    async fn sentinels_and_children_are_found() {
        if alone("sentinels_and_children_are_found").is_some() {
            return;
        }
        let root = Scratch::new();
        let me = std::process::id();
        let nothing = || Owner::new(Role::Trial, me, &[], &[]);
        // With only the sentinels, which must be found: nothing else listens here.
        let quiet = within(&root.0, vec![nothing()]);
        let before = take(&quiet).await.unwrap();
        assert!(
            socket_files(&root.0).unwrap().is_empty(),
            "the sentinel stays"
        );

        // One more of each kind, in this process.
        let extra = TcpListener::bind("127.0.0.1:0").unwrap();
        refused!(take(&quiet).await, Fault::Extra(_));
        let at = extra.local_addr().unwrap();
        let expected = within(&root.0, vec![Owner::new(Role::Trial, me, &[at], &[])]);
        let found = take(&expected).await.unwrap();
        refused!(found.unchanged(&before), Fault::Drift(_));
        drop(extra);
        refused!(take(&expected).await, Fault::Missing(_));
        let extra = TcpListener::bind("[::1]:0").unwrap();
        refused!(take(&quiet).await, Fault::Address(_));
        drop(extra);
        let extra = UdpSocket::bind("127.0.0.1:0").unwrap();
        refused!(take(&quiet).await, Fault::Extra(_));
        drop(extra);
        let extra = UdpSocket::bind("[::1]:0").unwrap();
        refused!(take(&quiet).await, Fault::Address(_));
        drop(extra);
        let extra = UnixListener::bind(root.0.join("extra")).unwrap();
        refused!(take(&quiet).await, Fault::Extra(_));
        drop(extra);
        // Closed, but its file is there.
        refused!(take(&quiet).await, Fault::Node(_));
        std::fs::remove_file(root.0.join("extra")).unwrap();
        let outside = Scratch::new();
        let extra = UnixListener::bind(outside.0.join("extra")).unwrap();
        refused!(take(&quiet).await, Fault::Address(_));
        drop(extra);

        // A listener, a connection to it, and then only what was accepted.
        let path = root.0.join("extra");
        let listener = UnixListener::bind(&path).unwrap();
        let expected = Owner::new(Role::Trial, me, &[], std::slice::from_ref(&path));
        let expected = within(&root.0, vec![expected]);
        let client = std::os::unix::net::UnixStream::connect(&path).unwrap();
        let (accepted, _) = listener.accept().unwrap();
        take(&expected).await.unwrap();
        drop(client);
        refused!(take(&expected).await, Fault::Unsettled(_));
        drop(accepted);
        take(&expected).await.unwrap();
        drop(listener);
        std::fs::remove_file(&path).unwrap();

        // A child: not declared, declared, and gone.
        let child = Listening::start();
        refused!(take(&quiet).await, Fault::Owner(_));
        let pid = child.0.id();
        let store = |at: &[SocketAddr]| Owner::new(Role::Store, pid, at, &[]);
        let declared = within(&root.0, vec![nothing(), store(&[child.1])]);
        take(&declared).await.unwrap();
        let silent = within(&root.0, vec![nothing(), store(&[])]);
        refused!(take(&silent).await, Fault::Extra(_));
        let mut gone = quiet.clone();
        gone.gone = [pid].into();
        refused!(take(&gone).await, Fault::Process(_));
        drop(child);
        refused!(take(&declared).await, Fault::Process(_));
        assert_eq!(take(&gone).await.unwrap().unchanged(&before), Ok(()));
    }

    /// After a failed step the store is ended and what it left is looked for.
    #[tokio::test]
    async fn a_failed_step_is_settled_by_looking() {
        if alone("a_failed_step_is_settled_by_looking").is_some() {
            return;
        }
        // Alone; with a child that ends with it; with one that outlives it for a while; and
        // one that is not ended at all.
        for (script, ends, gone) in [
            ("echo; exec sleep 20", true, true),
            ("sleep 3 & echo; wait", true, false),
            ("echo; exec sleep 3", false, false),
        ] {
            let root = Scratch::new();
            let children = Children::default();
            let mut command = Command::new("/bin/sh");
            command.args(["-c", script]).stdout(Stdio::piped());
            let kind = crate::children::Kind::Store;
            let mut store = children.spawn(kind, &mut command).unwrap();
            let mut line = String::new();
            let stdout = store.stdout().unwrap();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            let owners = vec![
                Owner::new(Role::Trial, std::process::id(), &[], &[]),
                Owner::new(Role::Store, store.id(), &[], &[]),
            ];
            let mut watch = Watch::new(&root.0, owners, Vec::new(), &children).unwrap();
            let failed = Err(anyhow::anyhow!("a test"));
            let stop = || {
                if ends {
                    store.end()?;
                }
                Ok(())
            };
            let done = settle(failed, &mut watch, &children, true, stop).await;
            assert_eq!(done.unwrap_err().to_string(), "a test");
            drop(store);
            children.close();
            assert_eq!(children.clean(), gone, "{script}");
        }
    }

    /// The trial's own steps and its three inventories, over the in-memory adapter and with
    /// `observe` in this process. No store runs.
    #[tokio::test]
    async fn the_trial_is_watched_at_every_stage() {
        if alone("the_trial_is_watched_at_every_stage").is_some() {
            return;
        }
        let steps = async {
            let scratch = Scratch::new();
            let root = Root::create(&scratch.0.join("t")).unwrap();
            let mut tasks = tokio::task::JoinSet::new();
            let (operator, at) = tests::observe_at(&root, &mut tasks).await;
            let owner = Owner::new(Role::Trial, std::process::id(), &[at], &[root.socket()]);
            let children = Children::default();
            let mut watch = Watch::new(root.path(), vec![owner], Vec::new(), &children).unwrap();
            assert!(!watch.alone(), "nothing was looked at");
            tests::watched(&root, &operator, async |stage| watch.check(stage).await).await;
            assert!(watch.alone());
            children.close();
            assert!(children.clean());
            let tools = &children.receipt("loki", "passed")["children"]["tool"];
            assert!(
                (9..=27).contains(&tools["reaped"].as_u64().unwrap()),
                "{tools}"
            );
            let report = watch.report().unwrap();
            let expected = serde_json::json!({"trial": {"descendants": 0,
                "tcp4_listening": ["127.0.0.1"], "tcp6_listening": [], "udp4_bound": [],
                "udp6_bound": [], "unix_bound": ["socket/logs"]}});
            for stage in ["started", "finished", "stopped"] {
                assert_eq!(report[stage], expected, "{stage}");
            }
        };
        tokio::task::LocalSet::new().run_until(steps).await;
    }
}

/// Inventories come in order, and a report needs all of them.
#[tokio::test]
async fn no_inventory_can_be_left_out() {
    let root = Scratch::new();
    let owners = || vec![Owner::new(Role::Trial, std::process::id(), &[], &[])];
    for stage in [Stage::Finished, Stage::Stopped] {
        let mut watch = Watch::new(&root.0, owners(), Vec::new(), &Children::default()).unwrap();
        let error = watch.check(stage).await.unwrap_err();
        assert!(error.to_string().contains("out of order"), "{error}");
        assert!(watch.report().is_err());
    }
}
