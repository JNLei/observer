//! What the processes of one trial listen on, compared with a manifest that names every
//! endpoint. Anything that is not exactly that, or cannot be told, is a [`Fault`].
//!
//! The rest is pure: [`collect`] judges what a [`Host`] reports, and only [`Macos`] runs
//! a tool. That is `lsof` alone, because `ps` is setuid and the sandbox profile of
//! `bench-storage.sh` refuses to start it. `lsof` exits alike for "nothing found" and for
//! an error, so this asks for every open file of every process: a process without sockets
//! still shows its directory and its program.
//!
//! It is an observation at three moments and keeps nobody out. See
//! `docs/implementation/p2-synthetic-log-swap.md` for what it cannot see.

use crate::children::{self, Children};
use anyhow::{ensure, Result};
use serde_json::{json, Value as Json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    io::{self, ErrorKind, Read},
    net::{SocketAddr, SocketAddrV4, TcpListener, UdpSocket},
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::UnixListener,
    },
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const TOOL: &str = "/usr/sbin/lsof";
/// Asks for every process with its parent and user.
const LIST: [&str; 4] = ["-nP", "-d", "cwd", "-F0pRu"];
const TOOL_TIME: Duration = Duration::from_secs(10);
const TOOL_BYTES: u64 = 16 << 20;
/// Most entries under the root, and how often a walk starts again when a directory goes
/// away under it, as a store's do.
const ENTRIES: usize = 100_000;
const WALKS: usize = 5;
/// How often to look again when a closing connection cannot be told from a listener.
const LOOKS: usize = 3;
const SETTLE: Duration = Duration::from_millis(200);
/// Most of a refused name's length that is told.
const NAME_BYTES: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    Tcp4,
    Tcp6,
    Udp4,
    Udp6,
    Unix,
}

impl Kind {
    pub const ALL: [Kind; 5] = [Kind::Tcp4, Kind::Tcp6, Kind::Udp4, Kind::Udp6, Kind::Unix];

    fn name(self) -> &'static str {
        match self {
            Kind::Tcp4 => "tcp4_listening",
            Kind::Tcp6 => "tcp6_listening",
            Kind::Udp4 => "udp4_bound",
            Kind::Udp6 => "udp6_bound",
            Kind::Unix => "unix_bound",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    /// This process: the reader and every relay.
    Trial,
    Observe,
    Store,
}

impl Role {
    fn name(self) -> &'static str {
        match self {
            Role::Trial => "trial",
            Role::Observe => "observe",
            Role::Store => "store",
        }
    }
}

/// Why there is no inventory. The text may name ports and paths, so it is for the
/// operator's terminal and no report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The manifest itself is incomplete or allows what it must not.
    Manifest(&'static str),
    /// The tool did not run, failed, complained, said nothing or too much.
    Tool(String),
    /// The tool said something this does not know how to read.
    Malformed(String),
    /// A sentinel of this kind was open and not found.
    Blind(Kind),
    /// A process is missing, another user's, not where it should be, or still there.
    Process(String),
    /// A process that is not declared has an endpoint.
    Owner(String),
    /// Not `127.0.0.1` and not a path under the root.
    Address(String),
    Extra(String),
    Missing(String),
    /// The socket files under the root are not the expected ones.
    Node(String),
    /// Something changed during or between inventories.
    Drift(String),
    /// A socket that may be a listener, or a connection about to go.
    Unsettled(String),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "listener inventory: {self:?}")
    }
}

impl std::error::Error for Fault {}

fn malformed<T>(what: impl Into<String>) -> Result<T, Fault> {
    Err(Fault::Malformed(what.into()))
}

/// A process the trial started, or the trial, and all it may listen on. Every kind must be
/// named: an empty list says that there is none.
#[derive(Clone, Debug)]
pub struct Owner {
    pub role: Role,
    pub pid: u32,
    pub endpoints: BTreeMap<Kind, Vec<String>>,
}

impl Owner {
    /// Nothing but these TCP addresses and socket paths.
    pub fn new(role: Role, pid: u32, tcp: &[SocketAddr], unix: &[PathBuf]) -> Self {
        let mut endpoints: BTreeMap<_, _> = Kind::ALL.map(|kind| (kind, Vec::new())).into();
        let tcp = tcp.iter().map(SocketAddr::to_string).collect();
        let unix = unix.iter().map(|p| p.to_string_lossy().into()).collect();
        endpoints.insert(Kind::Tcp4, tcp);
        endpoints.insert(Kind::Unix, unix);
        Owner {
            role,
            pid,
            endpoints,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Manifest {
    pub root: PathBuf,
    /// The user of every process and socket file.
    pub uid: u32,
    /// The trial first.
    pub owners: Vec<Owner>,
    /// Socket files that a killed process left behind.
    pub stale: Vec<PathBuf>,
    /// Processes that must have ended.
    pub gone: BTreeSet<u32>,
}

impl Manifest {
    fn holds(&self, path: &str) -> bool {
        // The tool escapes other characters, so such a path could not be compared.
        let plain = path
            .bytes()
            .all(|b| (b' '..=b'~').contains(&b) && b != b'\\');
        let inside = Path::new(path).strip_prefix(&self.root).is_ok_and(|rest| {
            rest.components().next().is_some()
                && rest.components().all(|c| matches!(c, Component::Normal(_)))
        });
        plain && inside
    }

    /// Whether a trial may listen there at all.
    fn allows(&self, kind: Kind, address: &str) -> bool {
        match kind {
            Kind::Tcp4 | Kind::Udp4 => address
                .parse::<SocketAddrV4>()
                .is_ok_and(|a| a.ip().octets() == [127, 0, 0, 1] && a.port() != 0),
            Kind::Tcp6 | Kind::Udp6 => false,
            Kind::Unix => self.holds(address),
        }
    }

    fn validate(&self) -> Result<(), Fault> {
        let wrong = |what| Err(Fault::Manifest(what));
        if !self.root.is_absolute() {
            return wrong("the root is relative");
        }
        if self.owners.first().map(|o| o.role) != Some(Role::Trial) {
            return wrong("the trial is not the first owner");
        }
        let (mut roles, mut pids) = (BTreeSet::new(), BTreeSet::new());
        let mut endpoints = BTreeSet::new();
        for owner in &self.owners {
            if !roles.insert(owner.role) || !pids.insert(owner.pid) || owner.pid == 0 {
                return wrong("an owner is there twice, or has no process");
            }
            if !Kind::ALL.iter().all(|k| owner.endpoints.contains_key(k)) {
                return wrong("a kind is not named");
            }
            for (kind, addresses) in &owner.endpoints {
                for address in addresses {
                    if !self.allows(*kind, address) {
                        return wrong("an address is not 127.0.0.1 or under the root");
                    }
                    if !endpoints.insert((*kind, address.clone())) {
                        return wrong("an endpoint is there twice");
                    }
                }
            }
        }
        for path in &self.stale {
            let path = path.to_string_lossy().into_owned();
            if !self.holds(&path) || !endpoints.insert((Kind::Unix, path)) {
                return wrong("a stale socket is in use or not under the root");
            }
        }
        if self.gone.iter().any(|pid| pids.contains(pid)) {
            return wrong("an owner is to be gone");
        }
        Ok(())
    }

    fn owner(&self, pid: u32) -> Option<&Owner> {
        self.owners.iter().find(|owner| owner.pid == pid)
    }

    /// The nearest declared owner of `pid` or above it. Every process of `tree` but the
    /// trial has its parent there.
    fn role_of(&self, mut pid: u32, tree: &BTreeMap<u32, Process>) -> Role {
        loop {
            match self.owner(pid) {
                Some(owner) => return owner.role,
                None => pid = tree[&pid].parent,
            }
        }
    }
}

/// What a tool did.
#[derive(Clone, Debug)]
pub struct Output {
    /// Its own process, which its list of processes must show.
    pub pid: u32,
    pub success: bool,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Where the facts come from.
pub trait Host {
    /// Run `lsof` with `arguments`.
    fn lsof(&mut self, arguments: &[String]) -> io::Result<Output>;
    /// Every socket file under `root` and its user.
    fn nodes(&mut self, root: &Path) -> Result<BTreeMap<PathBuf, u32>, Fault>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Process {
    parent: u32,
    uid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Endpoint {
    pub pid: u32,
    pub kind: Kind,
    pub address: String,
}

/// An inventory that is what its manifest says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Inventory {
    /// Every process of the trial, with the nearest declared one above it.
    processes: BTreeMap<u32, (Role, Process)>,
    endpoints: BTreeSet<(Role, Kind, String)>,
}

impl Inventory {
    /// Without what one owner had.
    fn without(mut self, role: Role) -> Self {
        self.processes.retain(|_, process| process.0 != role);
        self.endpoints.retain(|endpoint| endpoint.0 != role);
        self
    }

    fn pids(&self, role: Role) -> BTreeSet<u32> {
        let of = self.processes.iter().filter(|(_, p)| p.0 == role);
        of.map(|(pid, _)| *pid).collect()
    }

    /// The same processes and the same endpoints as `before`.
    pub fn unchanged(&self, before: &Inventory) -> Result<(), Fault> {
        if self.processes != before.processes {
            return Err(Fault::Drift("the processes".into()));
        }
        if self.endpoints != before.endpoints {
            return Err(Fault::Drift("the endpoints".into()));
        }
        Ok(())
    }

    /// For a report: no process number, no port, and paths from the root. Every kind is
    /// there for every owner, so that none is a statement and not an omission.
    fn redacted(&self, root: &Path) -> Json {
        let roles: BTreeSet<Role> = self.processes.values().map(|p| p.0).collect();
        let mut owners = json!({});
        for role in roles {
            let mut owner = json!({"descendants": self.pids(role).len() - 1});
            for kind in Kind::ALL {
                let of = |e: &&(Role, Kind, String)| (e.0, e.1) == (role, kind);
                let places = self.endpoints.iter().filter(of).map(|e| match kind {
                    Kind::Unix => Path::new(&e.2)
                        .strip_prefix(root)
                        .map_or("?".into(), |path| path.to_string_lossy().into_owned()),
                    _ => "127.0.0.1".into(),
                });
                owner[kind.name()] = places.collect();
            }
            owners[role.name()] = owner;
        }
        owners
    }
}

/// What a run of the tool said, if it said so without any complaint.
fn said(output: io::Result<Output>) -> Result<(u32, String), Fault> {
    let output = output.map_err(|error| Fault::Tool(format!("not run: {error}")))?;
    if !output.success || !output.stderr.is_empty() {
        let text: String = String::from_utf8_lossy(&output.stderr)
            .chars()
            .take(200)
            .collect();
        return Err(Fault::Tool(format!("success {}: {text:?}", output.success)));
    }
    if output.stdout.is_empty() {
        return Err(Fault::Tool("said nothing".into()));
    }
    match String::from_utf8(output.stdout) {
        Ok(text) => Ok((output.pid, text)),
        Err(_) => malformed("not UTF-8"),
    }
}

/// One line of `lsof -F0`: fields of a letter and a value, each ended by NUL.
type Fields<'a> = Vec<(char, &'a str)>;

fn only<'a>(fields: &Fields<'a>, tag: char) -> Result<Option<&'a str>, Fault> {
    let mut of = fields.iter().filter(|field| field.0 == tag);
    match (of.next(), of.next()) {
        (found, None) => Ok(found.map(|field| field.1)),
        _ => malformed(format!("field {tag} twice")),
    }
}

/// Every process with its parent, user and open files.
fn parse(text: &str) -> Result<BTreeMap<u32, (Process, Vec<Fields<'_>>)>, Fault> {
    let Some(text) = text.strip_suffix('\n') else {
        return malformed("cut off");
    };
    let mut processes = BTreeMap::new();
    let mut current = None;
    for line in text.split('\n') {
        let Some(line) = line.strip_suffix('\0') else {
            return malformed("a line without its end");
        };
        let mut fields = Fields::new();
        for field in line.split('\0') {
            let Some(tag) = field.chars().next().filter(|c| "pRuftPTnd".contains(*c)) else {
                return malformed("an unknown field");
            };
            fields.push((tag, &field[1..]));
        }
        let number = |tag| match only(&fields, tag)?.map(str::parse::<u32>) {
            Some(Ok(number)) => Ok(number),
            _ => malformed(format!("field {tag} is no number")),
        };
        match fields[0].0 {
            'p' if fields.len() == 3 => {
                let (pid, parent, uid) = (number('p')?, number('R')?, number('u')?);
                let process = (Process { parent, uid }, Vec::new());
                if processes.insert(pid, process).is_some() {
                    return malformed("a process twice");
                }
                current = Some(pid);
            }
            'f' if fields.iter().all(|field| !"pRu".contains(field.0)) => {
                let files = current.and_then(|pid| processes.get_mut(&pid));
                let Some((_, files)) = files else {
                    return malformed("a file of no process");
                };
                files.push(fields);
            }
            _ => return malformed("a line of another kind"),
        }
    }
    Ok(processes)
}

/// The trial and all its descendants, without the tool that reports them. The tool is a
/// child of the trial, so a list without it is blind.
fn tree(output: io::Result<Output>, manifest: &Manifest) -> Result<BTreeMap<u32, Process>, Fault> {
    let (tool, text) = said(output)?;
    let trial = manifest.owners[0].pid;
    let mut all: BTreeMap<u32, Process> = parse(&text)?
        .into_iter()
        .map(|(pid, (process, _))| (pid, process))
        .collect();
    if all.remove(&tool).is_none_or(|p| p.parent != trial) {
        return Err(Fault::Process("the tool does not show itself".into()));
    }
    if let Some(pid) = manifest.gone.iter().find(|pid| all.contains_key(pid)) {
        return Err(Fault::Process(format!("{pid} is still there")));
    }
    let mut family = BTreeSet::from([trial]);
    loop {
        let more: Vec<u32> = all
            .iter()
            .filter(|(pid, p)| family.contains(&p.parent) && !family.contains(pid))
            .map(|(pid, _)| *pid)
            .collect();
        if more.is_empty() {
            break;
        }
        family.extend(more);
    }
    all.retain(|pid, _| family.contains(pid));
    for owner in &manifest.owners {
        let process = all.get(&owner.pid);
        if process.is_none_or(|p| owner.pid != trial && p.parent != trial) {
            let name = owner.role.name();
            return Err(Fault::Process(format!("{name} is not running")));
        }
    }
    if all.values().any(|process| process.uid != manifest.uid) {
        return Err(Fault::Process("one belongs to another user".into()));
    }
    Ok(all)
}

/// What one open file says about listening.
enum Socket {
    /// No socket, or one that nobody can reach.
    None,
    /// The other end of a Unix connection.
    Peer(String),
    Bound(Kind, String),
}

fn socket(fields: &Fields<'_>) -> Result<Socket, Fault> {
    let descriptor = fields[0].1;
    let place = ["cwd", "rtd", "twd", "txt"].contains(&descriptor);
    let number = !descriptor.is_empty() && descriptor.bytes().all(|b| b.is_ascii_digit());
    if !(place || number) {
        return malformed("an unknown descriptor");
    }
    let Some(form) = only(fields, 't')? else {
        return malformed("a file without a type");
    };
    let six = match form {
        "DIR" | "REG" | "CHR" | "FIFO" | "LINK" | "PIPE" | "KQUEUE" | "PSXSHM" | "PSXSEM" => {
            return Ok(Socket::None)
        }
        "IPv4" | "unix" => false,
        "IPv6" => true,
        // Among them sockets of other families, and ones that could not be read.
        _ => return malformed("a file of a type that is not judged"),
    };
    let Some(name) = only(fields, 'n')? else {
        return malformed("a socket without a name");
    };
    if form == "unix" {
        return match name.strip_prefix("->") {
            Some("(none)") => Ok(Socket::None),
            Some(peer) if peer.starts_with("0x") => Ok(Socket::Peer(peer.into())),
            Some(_) => malformed("a Unix socket's peer"),
            None if name.is_empty() => malformed("a Unix socket without a name"),
            None => Ok(Socket::Bound(Kind::Unix, name.into())),
        };
    }
    let (local, connected) = match name.split_once("->") {
        Some((local, _)) => (local, true),
        None => (name, false),
    };
    if local
        .rsplit_once(':')
        .is_none_or(|(_, port)| port != "*" && !port.parse::<u16>().is_ok_and(|port| port != 0))
    {
        return malformed("an address without a port");
    }
    let unbound = local == "*:*";
    match only(fields, 'P')? {
        Some("TCP") => {
            let states = fields.iter().filter(|field| field.0 == 'T');
            let mut states = states.filter_map(|field| field.1.strip_prefix("ST="));
            let (Some(state), None) = (states.next(), states.next()) else {
                return malformed("a TCP socket without one state");
            };
            match state {
                "LISTEN" if connected || unbound => malformed("a listener without an address"),
                "LISTEN" => Ok(Socket::Bound(
                    if six { Kind::Tcp6 } else { Kind::Tcp4 },
                    local.into(),
                )),
                _ if connected || (state == "CLOSED" && unbound) => Ok(Socket::None),
                _ => Err(Fault::Unsettled(format!("TCP {local} is {state}"))),
            }
        }
        Some("UDP") if unbound => Ok(Socket::None),
        // Also a connected one: it holds its port.
        Some("UDP") => Ok(Socket::Bound(
            if six { Kind::Udp6 } else { Kind::Udp4 },
            local.into(),
        )),
        _ => malformed("another protocol over IP"),
    }
}

/// What may be said of a refused record: numbers, and words from fixed lists. Of its name
/// only what [`form_of`] gives. Nothing here says what the socket is for or whether it may
/// be there.
fn context(role: Role, descendant: bool, pid: u32, fields: &Fields<'_>) -> String {
    const DESCRIPTORS: [&str; 6] = ["cwd", "rtd", "twd", "txt", "err", "NOFD"];
    const TYPES: [&str; 19] = [
        "DIR", "REG", "CHR", "FIFO", "LINK", "PIPE", "KQUEUE", "PSXSHM", "PSXSEM", "IPv4", "IPv6",
        "unix", "systm", "vsock", "sock", "key", "rte", "ndrv", "unknown",
    ];
    const PROTOCOLS: [&str; 5] = ["TCP", "UDP", "ICMP", "ICMPV6", "IP"];
    // The first of each. `-` is none, `other` is one that is not on the list.
    let first = |tag| fields.iter().find(|f| f.0 == tag).map(|f| f.1);
    let listed = |value: Option<&str>, list: &[&'static str]| match value {
        None => "-",
        Some(value) => list.iter().find(|w| **w == value).map_or("other", |w| w),
    };
    let descriptor = first('f');
    let descriptor = match descriptor.and_then(|d| d.parse::<u32>().ok()) {
        Some(number) => number.to_string(),
        None => listed(descriptor, &DESCRIPTORS).into(),
    };
    format!(
        "role={} descendant={descendant} pid={pid} fd={descriptor} type={} protocol={} name={}",
        role.name(),
        listed(first('t'), &TYPES),
        listed(first('P'), &PROTOCOLS),
        form_of(first('n')),
    )
}

/// The form of a name, and never any of its text: a fixed word, the numbers of a kernel
/// control, and the length up to [`NAME_BYTES`]. The bracketed forms are as `lsof`'s source
/// writes them upstream; the installed tool was not checked.
fn form_of(name: Option<&str>) -> String {
    let Some(name) = name else {
        return "-".into();
    };
    let length = match name.len() {
        length if length > NAME_BYTES => format!("{NAME_BYTES}+"),
        length => length.to_string(),
    };
    // `[ctl NAME id N unit N]`, with nothing else. The name is passed over.
    let control = || {
        let inner = name.strip_prefix("[ctl ")?.strip_suffix(']')?;
        let mut words = inner.split(' ');
        words.next()?;
        let mut number = |label| {
            (words.next() == Some(label)).then_some(())?;
            words.next()?.parse::<u32>().ok()
        };
        let (id, unit) = (number("id")?, number("unit")?);
        words.next().is_none().then_some(())?;
        Some(format!("control(id={id} unit={unit} bytes={length})"))
    };
    if let Some(control) = control() {
        return control;
    }
    let form = match name {
        "" => "empty",
        _ if name.starts_with("[ctl ") => "control",
        _ if name.starts_with("[evt ") => "event",
        _ if name.starts_with("->") => "peer",
        _ if name.starts_with('/') => "path",
        _ => "other",
    };
    format!("{form}(bytes={length})")
}

/// Every endpoint of `tree`. A process that shows no directory or program was not read.
fn endpoints(
    text: &str,
    tree: &BTreeMap<u32, Process>,
    manifest: &Manifest,
) -> Result<Vec<Endpoint>, Fault> {
    let processes = parse(text)?;
    if !processes.keys().eq(tree.keys()) {
        return malformed("other processes than were asked for");
    }
    let (mut bound, mut peers) = (BTreeMap::new(), BTreeSet::new());
    for (pid, (process, files)) in &processes {
        if *process != tree[pid] {
            return Err(Fault::Drift("a process, while it was read".into()));
        }
        let shows = |what| files.iter().any(|fields| fields[0].1 == what);
        if !shows("cwd") || !shows("txt") {
            return malformed("a process that could not be read");
        }
        for fields in files {
            // Says which record was refused. The refusal itself stays as it is.
            let refused = |fault| match fault {
                Fault::Malformed(what) => {
                    let role = manifest.role_of(*pid, tree);
                    let record = context(role, manifest.owner(*pid).is_none(), *pid, fields);
                    Fault::Malformed(format!("{what}; {record}"))
                }
                other => other,
            };
            let (kind, address) = match socket(fields).map_err(refused)? {
                Socket::None => continue,
                Socket::Peer(peer) => {
                    peers.insert(peer);
                    continue;
                }
                Socket::Bound(kind, address) => (kind, address),
            };
            let device = only(fields, 'd').map_err(refused)?;
            let Some(device) = device.filter(|d| d.starts_with("0x")) else {
                return malformed("a socket without an identity").map_err(refused);
            };
            // One socket may have several descriptors.
            let same = (kind, address.clone());
            let old = bound.insert((*pid, device.to_owned()), same.clone());
            if old.is_some_and(|old| old != same) {
                return malformed("a socket with two addresses").map_err(refused);
            }
        }
    }
    // The accepting end of a Unix connection bears the listener's path. It is told apart
    // by being somebody's peer, which a listener never is.
    let (taken, listening): (Vec<_>, Vec<_>) = bound
        .into_iter()
        .partition(|((_, device), (kind, _))| *kind == Kind::Unix && peers.contains(device));
    let flat = |((pid, _), (kind, address))| Endpoint { pid, kind, address };
    let listening: Vec<Endpoint> = listening.into_iter().map(flat).collect();
    for end in taken.into_iter().map(flat) {
        if !listening.contains(&end) {
            let Endpoint { address, .. } = end;
            return Err(Fault::Unsettled(format!("only connections at {address}")));
        }
    }
    Ok(listening)
}

/// One inventory, if it is exactly `manifest`. `sentinels` are open in the trial, one of
/// every kind, and must all be found.
pub fn collect(
    host: &mut impl Host,
    manifest: &Manifest,
    sentinels: &[Endpoint],
) -> Result<Inventory, Fault> {
    manifest.validate()?;
    let trial = manifest.owners[0].pid;
    for kind in Kind::ALL {
        let mut of = sentinels.iter().filter(|s| s.kind == kind);
        if !matches!((of.next(), of.next()), (Some(s), None) if s.pid == trial) {
            return Err(Fault::Manifest("not one sentinel of each kind"));
        }
    }
    let list = LIST.map(String::from);
    let before = tree(host.lsof(&list), manifest)?;
    let pids: Vec<String> = before.keys().map(u32::to_string).collect();
    let files = ["-nP", "-p", &pids.join(","), "-F0pRuftPTnd"].map(String::from);
    let (_, text) = said(host.lsof(&files))?;
    let mut found = endpoints(&text, &before, manifest)?;
    let nodes = host.nodes(&manifest.root)?;
    if tree(host.lsof(&list), manifest)? != before {
        return Err(Fault::Drift("the processes, during an inventory".into()));
    }

    let mut files: BTreeSet<PathBuf> = manifest.stale.iter().cloned().collect();
    for sentinel in sentinels {
        let at = found.iter().position(|endpoint| endpoint == sentinel);
        found.remove(at.ok_or(Fault::Blind(sentinel.kind))?);
        if sentinel.kind == Kind::Unix {
            files.insert(sentinel.address.clone().into());
        }
    }
    let mut seen = BTreeSet::new();
    for Endpoint { pid, kind, address } in found {
        let what = format!("{} {address}", kind.name());
        let Some(owner) = manifest.owner(pid) else {
            return Err(Fault::Owner(what));
        };
        let what = format!("{} {what}", owner.role.name());
        if !manifest.allows(kind, &address) {
            return Err(Fault::Address(what));
        }
        if !owner.endpoints[&kind].contains(&address) {
            return Err(Fault::Extra(what));
        }
        if !seen.insert((owner.role, kind, address)) {
            // A second socket at one path may be a connection whose other end has gone.
            return Err(match kind {
                Kind::Unix => Fault::Unsettled(what),
                _ => Fault::Extra(what),
            });
        }
    }
    for owner in &manifest.owners {
        for (kind, addresses) in &owner.endpoints {
            for address in addresses {
                if !seen.contains(&(owner.role, *kind, address.clone())) {
                    let (role, kind) = (owner.role.name(), kind.name());
                    return Err(Fault::Missing(format!("{role} {kind} {address}")));
                }
                if *kind == Kind::Unix {
                    files.insert(address.into());
                }
            }
        }
    }
    if let Some(path) = nodes.keys().find(|path| !files.contains(*path)) {
        return Err(Fault::Node(format!("{} is extra", path.display())));
    }
    if let Some(path) = files.iter().find(|path| !nodes.contains_key(*path)) {
        return Err(Fault::Node(format!("{} is missing", path.display())));
    }
    if nodes.values().any(|uid| *uid != manifest.uid) {
        return Err(Fault::Node("one belongs to another user".into()));
    }

    Ok(Inventory {
        processes: before
            .iter()
            .map(|(pid, process)| (*pid, (manifest.role_of(*pid, &before), process.clone())))
            .collect(),
        endpoints: seen,
    })
}

/// The store and its descendants as they are now.
pub(super) fn store_family(
    host: &mut impl Host,
    manifest: &Manifest,
) -> Result<BTreeSet<u32>, Fault> {
    let now = tree(host.lsof(&LIST.map(String::from)), manifest)?;
    let store = |pid: &u32| manifest.role_of(*pid, &now) == Role::Store;
    Ok(now.keys().copied().filter(store).collect())
}

/// That all of `gone` has ended, and that the owners are there and have no other process.
/// It looks at processes alone, and judges no listener.
pub(super) fn nothing_left(host: &mut impl Host, manifest: &Manifest) -> Result<(), Fault> {
    if manifest.gone.is_empty() {
        return Err(Fault::Manifest("nothing is known to be gone"));
    }
    let now = tree(host.lsof(&LIST.map(String::from)), manifest)?;
    if now.len() != manifest.owners.len() {
        return Err(Fault::Process("one is there that nobody declared".into()));
    }
    Ok(())
}

/// This Mac, with its tools in the account of the trial's children.
pub struct Macos(pub Children);

impl Host for Macos {
    fn lsof(&mut self, arguments: &[String]) -> io::Result<Output> {
        if !cfg!(target_os = "macos") {
            return Err(io::Error::new(ErrorKind::Unsupported, "macOS only"));
        }
        run_tool(Path::new(TOOL), arguments, TOOL_TIME, &self.0)
    }

    fn nodes(&mut self, root: &Path) -> Result<BTreeMap<PathBuf, u32>, Fault> {
        socket_files(root)
    }
}

/// Run a tool with no input and no environment, for at most `time` or until the account is
/// closed. It is gone when this returns, and so are the readers of what it says.
pub(super) fn run_tool(
    tool: &Path,
    arguments: &[String],
    time: Duration,
    children: &Children,
) -> io::Result<Output> {
    let end = Instant::now() + time;
    let mut command = Command::new(tool);
    command
        .args(arguments)
        .env_clear()
        .env("LC_ALL", "C")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = children.spawn(children::Kind::Tool, &mut command)?;
    // Beyond the limit the pipe closes, which ends the tool with a failure.
    fn all(pipe: Option<impl Read>) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        if let Some(pipe) = pipe {
            pipe.take(TOOL_BYTES + 1).read_to_end(&mut bytes)?;
        }
        Ok(bytes)
    }
    let (stdout, stderr) = (child.stdout(), child.stderr());
    let (stdout, stderr) = (
        std::thread::spawn(move || all(stdout)),
        std::thread::spawn(move || all(stderr)),
    );
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) if children.is_closed() => break Err(io::Error::other("cancelled")),
            Ok(None) if Instant::now() < end => std::thread::sleep(Duration::from_millis(5)),
            Ok(None) => break Err(io::Error::new(ErrorKind::TimedOut, "took too long")),
            Err(error) => break Err(error),
        }
    };
    if status.is_err() {
        // The account has what came of it. The tool has failed either way.
        let _ = child.end();
    }
    let join = |reader: std::thread::JoinHandle<io::Result<Vec<u8>>>| {
        reader
            .join()
            .map_err(|_| io::Error::other("reading it failed"))?
    };
    let (stdout, stderr) = (join(stdout), join(stderr));
    let (status, stdout, stderr) = (status?, stdout?, stderr?);
    if stdout.len() as u64 > TOOL_BYTES || stderr.len() as u64 > TOOL_BYTES {
        return Err(io::Error::other("said too much"));
    }
    Ok(Output {
        pid: child.id(),
        success: status.success(),
        stdout,
        stderr,
    })
}

/// Every socket file under `root`, following no link. Only a walk that saw everything
/// counts.
pub(super) fn socket_files(root: &Path) -> Result<BTreeMap<PathBuf, u32>, Fault> {
    let walk = || -> io::Result<BTreeMap<PathBuf, u32>> {
        let (mut found, mut entries) = (BTreeMap::new(), 0);
        let mut directories = vec![root.to_owned()];
        while let Some(directory) = directories.pop() {
            for entry in std::fs::read_dir(&directory)? {
                let entry = entry?;
                entries += 1;
                if entries > ENTRIES {
                    return Err(io::Error::other("too many files"));
                }
                let kind = entry.file_type()?;
                if kind.is_dir() {
                    directories.push(entry.path());
                } else if kind.is_socket() {
                    found.insert(entry.path(), entry.metadata()?.uid());
                }
            }
        }
        Ok(found)
    };
    for _ in 0..WALKS {
        match walk() {
            Ok(found) => return Ok(found),
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(Fault::Node(format!("not read: {error}"))),
        }
    }
    Err(Fault::Node("the root does not hold still".into()))
}

/// One open socket of every kind, in this process, for as long as an inventory takes.
pub(super) struct Sentinels {
    tcp: [TcpListener; 2],
    udp: [UdpSocket; 2],
    _unix: UnixListener,
    path: PathBuf,
}

impl Sentinels {
    pub fn open(root: &Path) -> io::Result<Self> {
        let path = root.join("sentinel");
        Ok(Sentinels {
            tcp: [
                TcpListener::bind("127.0.0.1:0")?,
                TcpListener::bind("[::1]:0")?,
            ],
            udp: [UdpSocket::bind("127.0.0.1:0")?, UdpSocket::bind("[::1]:0")?],
            _unix: UnixListener::bind(&path)?,
            path,
        })
    }

    pub fn endpoints(&self) -> io::Result<Vec<Endpoint>> {
        let pid = std::process::id();
        let at = |kind, address: String| Endpoint { pid, kind, address };
        let [tcp4, tcp6] = &self.tcp;
        let [udp4, udp6] = &self.udp;
        Ok(vec![
            at(Kind::Tcp4, tcp4.local_addr()?.to_string()),
            at(Kind::Tcp6, tcp6.local_addr()?.to_string()),
            at(Kind::Udp4, udp4.local_addr()?.to_string()),
            at(Kind::Udp6, udp6.local_addr()?.to_string()),
            at(Kind::Unix, self.path.to_string_lossy().into_owned()),
        ])
    }
}

impl Drop for Sentinels {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// An inventory of this Mac. It looks again only for [`Fault::Unsettled`], and off this
/// thread, so that closing connections can finish meanwhile.
pub(super) async fn take(manifest: &Manifest, children: &Children) -> Result<Inventory, Fault> {
    let mut look = 1;
    loop {
        let (manifest, children) = (manifest.clone(), children.clone());
        let once = tokio::task::spawn_blocking(move || {
            let failed = |error: io::Error| Fault::Tool(format!("sentinels: {error}"));
            let sentinels = Sentinels::open(&manifest.root).map_err(failed)?;
            let open = sentinels.endpoints().map_err(failed)?;
            collect(&mut Macos(children), &manifest, &open)
        });
        let found = once.await;
        match found.unwrap_or_else(|_| Err(Fault::Tool("did not finish".into()))) {
            Err(Fault::Unsettled(_)) if look < LOOKS => look += 1,
            done => return done,
        }
        tokio::time::sleep(SETTLE).await;
    }
}

/// When the trial is looked at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// Store, relay and reader are up, before the first query.
    Started,
    /// After the queries and controls, with the same things up.
    Finished,
    /// After the last step, with the store killed and the rest up.
    Stopped,
}

/// The inventories of one trial, each compared with the one before.
pub struct Watch {
    manifest: Manifest,
    children: Children,
    stale: Vec<PathBuf>,
    before: Option<Inventory>,
    report: Vec<(Stage, Json)>,
}

impl Watch {
    /// `owners` are what runs at [`Stage::Started`], the trial first. `stale` is what the
    /// store leaves behind when it is killed. The tools go into the account of `children`.
    pub fn new(
        root: &Path,
        owners: Vec<Owner>,
        stale: Vec<PathBuf>,
        children: &Children,
    ) -> Result<Self> {
        let manifest = Manifest {
            root: root.to_owned(),
            uid: std::fs::symlink_metadata(root)?.uid(),
            owners,
            stale: Vec::new(),
            gone: BTreeSet::new(),
        };
        manifest.validate()?;
        Ok(Watch {
            manifest,
            children: children.clone(),
            stale,
            before: None,
            report: Vec::new(),
        })
    }

    pub async fn check(&mut self, stage: Stage) -> Result<()> {
        let order = [Stage::Started, Stage::Finished, Stage::Stopped];
        ensure!(
            order.get(self.report.len()) == Some(&stage),
            "an inventory out of order"
        );
        if stage == Stage::Stopped {
            self.store_ended();
        }
        let now = take(&self.manifest, &self.children).await?;
        if let Some(before) = &self.before {
            now.unchanged(before)?;
        }
        let redacted = now.redacted(&self.manifest.root);
        self.report.push((stage, redacted));
        self.before = Some(now);
        Ok(())
    }

    /// From now on its processes must be gone.
    fn store_ended(&mut self) {
        if let Some(before) = self.before.take() {
            self.manifest.gone.extend(before.pids(Role::Store));
            self.before = Some(before.without(Role::Store));
        }
        self.manifest.owners.retain(|o| o.role != Role::Store);
        self.manifest.stale.append(&mut self.stale);
    }

    /// Whether the last inventory, with the store ended, showed no process but the owners.
    pub fn alone(&self) -> bool {
        let last = self.before.as_ref().filter(|_| self.report.len() == 3);
        last.is_some_and(|last| last.processes.len() == self.manifest.owners.len())
    }

    /// The same after a failed step, when there is no such inventory: look at the store's
    /// processes if it is still `running`, end it with `stop`, and look that they are gone.
    /// An error means that it is not known.
    pub async fn cleared(
        &mut self,
        running: bool,
        stop: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let mut family = BTreeSet::new();
        if running {
            family = self.ask(store_family).await?;
        }
        stop()?;
        self.store_ended();
        self.manifest.gone.extend(family);
        Ok(self.ask(nothing_left).await?)
    }

    /// Ask about the processes, off this thread as in [`take`].
    async fn ask<T: Send + 'static>(
        &self,
        what: fn(&mut Macos, &Manifest) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let (mut host, manifest) = (Macos(self.children.clone()), self.manifest.clone());
        let asked = tokio::task::spawn_blocking(move || what(&mut host, &manifest)).await;
        asked.unwrap_or_else(|_| Err(Fault::Tool("did not finish".into())))
    }

    /// What was found, if every inventory was made.
    pub fn report(self) -> Result<Json> {
        ensure!(self.report.len() == 3, "an inventory is missing");
        let mut report = json!({"sentinels_found_each_time": Kind::ALL.map(Kind::name)});
        for (stage, found) in self.report {
            report[format!("{stage:?}").to_lowercase()] = found;
        }
        Ok(report)
    }
}
