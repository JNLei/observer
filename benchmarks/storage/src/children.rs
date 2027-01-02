//! The processes that one attempt of the draft log reads starts itself: each has one owner
//! from its start until its parent has its exit status, and there is an account of all.
//!
//! Only a status from waiting for a child counts as its end. A signal that was sent, an
//! error, or a limit that passed never does. The limits here say that a cleanup failed; they
//! do not end the waiting, because a process that is let go can no longer be proven gone. No
//! process is addressed by its number, and descendants are not seen here at all: the
//! listener inventory looks for those.

use crate::bbolt_server::Awaited;
use serde_json::{json, Value as Json};
use std::{
    io::{self, Write},
    os::unix::process::ExitStatusExt,
    process::{ChildStderr, ChildStdout, Command, ExitStatus},
    sync::{
        mpsc::{channel, RecvTimeoutError},
        Arc, Mutex, MutexGuard, PoisonError,
    },
    time::{Duration, Instant},
};

/// How long one child may take to go before its cleanup counts as failed.
const REAP_TIME: Duration = Duration::from_secs(10);
/// "No child processes", on macOS and Linux alike.
const ECHILD: i32 = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Observe,
    Store,
    /// A run of `lsof`.
    Tool,
}

#[derive(Default)]
struct State {
    closed: bool,
    /// Every child that was started, and its status once it was reaped.
    made: Vec<(Kind, Option<ExitStatus>)>,
    /// Something went wrong in a cleanup, also if it succeeded later.
    flagged: bool,
    /// An inventory found no descendant left.
    no_descendants: bool,
    /// See [`Children::shared`].
    shared: bool,
}

/// The only place where an attempt starts a process. Clones are the same account. What is said
/// here of ending a child is not so for a [`Children::shared`] one.
#[derive(Clone, Default)]
pub struct Children(Arc<Mutex<State>>);

impl Children {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// For a store outside the log reads, where nobody reads an account: [`Owned::end`] is one
    /// signal and one wait, the first error ends it, and dropping the child does nothing.
    pub(crate) fn shared() -> Self {
        let children = Children::default();
        children.state().shared = true;
        children
    }

    /// Start a child, unless the account is closed. Both happen under one lock, so that none
    /// starts after [`Children::close`] has returned.
    pub fn spawn(&self, kind: Kind, command: &mut Command) -> io::Result<Owned> {
        let mut state = self.state();
        if state.closed {
            return Err(io::Error::other("the attempt is ending: nothing starts"));
        }
        let mut child = command.spawn()?;
        state.made.push((kind, None));
        if kind != Kind::Tool {
            state.no_descendants = false;
        }
        Ok(Owned {
            id: child.id(),
            stdout: child.stdout.take(),
            stderr: child.stderr.take(),
            child: Box::new(child),
            shared: state.shared,
            index: state.made.len() - 1,
            children: self.clone(),
        })
    }

    /// Nothing starts from now on.
    pub fn close(&self) {
        self.state().closed = true;
    }

    pub fn is_closed(&self) -> bool {
        self.state().closed
    }

    /// The inventories of a trial that held saw the store's descendants gone and no other.
    pub fn no_descendants(&self) {
        self.state().no_descendants = true;
    }

    /// The cleanup failed, whatever comes after. It must not panic, also when nobody reads the
    /// terminal any more, because a child may be waited for right now.
    fn flag(&self, what: &str) {
        self.state().flagged = true;
        let _ = writeln!(io::stderr(), "cleanup: {what}");
    }

    /// Close, and then end `runtime` with all its helper threads, however long they take.
    /// Over `limit` it is a failure.
    pub fn shut_down(&self, runtime: tokio::runtime::Runtime, limit: Duration) {
        self.close();
        let (done, waiting) = channel::<()>();
        let children = self.clone();
        let watch = std::thread::spawn(move || {
            if waiting.recv_timeout(limit) == Err(RecvTimeoutError::Timeout) {
                children.flag("helpers took too long; still waiting for them");
            }
        });
        drop(runtime);
        drop(done);
        if watch.join().is_err() {
            self.flag("the limit on helpers was not watched");
        }
    }

    /// Whether everything that was started is proven gone, and nothing can start any more.
    pub fn clean(&self) -> bool {
        let state = self.state();
        state.closed
            && !state.flagged
            && state.made.iter().all(|(_, status)| status.is_some())
            && state.descendants() != "unverified"
    }

    /// The account for the script, which judges it again. Fixed words, counts, and how each
    /// child ended: no process number, path, port or error text.
    pub fn receipt(&self, store: &str, outcome: &str) -> Json {
        let state = self.state();
        let of = |kind| {
            let made = || state.made.iter().filter(move |made| made.0 == kind);
            let ended: Vec<String> = made().filter_map(|made| made.1).map(told).collect();
            json!({"started": made().count(), "reaped": ended.len(), "ended": ended})
        };
        json!({
            "version": 1,
            "store": store,
            "outcome": outcome,
            "closed": state.closed,
            "flagged": state.flagged,
            "descendants": state.descendants(),
            "children": {
                "observe": of(Kind::Observe),
                "store": of(Kind::Store),
                "tool": of(Kind::Tool),
            },
        })
    }
}

impl State {
    fn descendants(&self) -> &'static str {
        if self.made.iter().all(|(kind, _)| *kind == Kind::Tool) {
            "none_started"
        } else if self.no_descendants {
            "gone"
        } else {
            "unverified"
        }
    }
}

fn told(status: ExitStatus) -> String {
    match (status.code(), status.signal()) {
        (Some(code), _) => format!("exit {code}"),
        (None, Some(signal)) => format!("signal {signal}"),
        (None, None) => "unknown".into(),
    }
}

/// Closes the account when it goes, so also when its owner is cancelled or panics.
pub struct Closes<'a>(pub &'a Children);

impl Drop for Closes<'_> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// One child. Dropping it ends it and waits for it.
pub struct Owned {
    child: Box<dyn Awaited + Send + Sync>,
    id: u32,
    stdout: Option<ChildStdout>,
    stderr: Option<ChildStderr>,
    shared: bool,
    index: usize,
    children: Children,
}

impl Owned {
    pub fn id(&self) -> u32 {
        self.id
    }

    pub fn stdout(&mut self) -> Option<ChildStdout> {
        self.stdout.take()
    }

    pub fn stderr(&mut self) -> Option<ChildStderr> {
        self.stderr.take()
    }

    fn reaped(&self, status: ExitStatus) {
        self.children.state().made[self.index].1 = Some(status);
    }

    pub fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
        let status = self.child.try_wait()?;
        if let Some(status) = status {
            self.reaped(status);
        }
        Ok(status)
    }

    /// Kill it if it runs, and wait until it is reaped. Returns how it ended, or the first
    /// error on the way there, also if it is gone in the end. Afterwards it does nothing.
    pub fn end(&mut self) -> io::Result<ExitStatus> {
        if self.shared {
            self.child.kill()?;
            return self.child.wait();
        }
        let (status, error) = end(&mut *self.child, REAP_TIME, |what| self.children.flag(what));
        if let Some(status) = status {
            self.reaped(status);
        }
        match (status, error) {
            (Some(status), None) => Ok(status),
            (_, error) => Err(error.unwrap_or_else(|| io::Error::other("no status"))),
        }
    }
}

impl Drop for Owned {
    /// An error is in the account already, where it cannot be overlooked.
    fn drop(&mut self) {
        if !self.shared {
            let _ = self.end();
        }
    }
}

/// Returns without a status only if the system says that there is no such child, so that there
/// is nothing left to own. Every other error is told once and tried again.
fn end(
    child: &mut dyn Awaited,
    limit: Duration,
    flag: impl Fn(&str),
) -> (Option<ExitStatus>, Option<io::Error>) {
    let began = Instant::now();
    let (mut sent, mut late) = (false, false);
    let mut first: Option<io::Error> = None;
    loop {
        let mut failed = |what: &str, error: io::Error| {
            if first.is_none() {
                flag(what);
                first = Some(error);
            }
        };
        match child.try_wait() {
            Ok(Some(status)) => return (Some(status), first),
            Ok(None) if !sent => match child.kill() {
                Ok(()) => sent = true,
                Err(error) => failed("a child could not be killed; still trying", error),
            },
            Ok(None) => {}
            Err(error) => {
                let lost = error.raw_os_error() == Some(ECHILD);
                failed("waiting for a child failed", error);
                if lost {
                    return (None, first);
                }
            }
        }
        if !late && began.elapsed() >= limit {
            late = true;
            flag("a child took too long to go; still waiting for it");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::{
        cell::RefCell,
        collections::VecDeque,
        process::Stdio,
        sync::atomic::{AtomicUsize, Ordering},
    };

    /// Run this test again in a process of its own, with this standard error. False here, and
    /// true there.
    pub(crate) fn alone(test: &str, stderr: Stdio) -> bool {
        const ALONE: &str = "OBS_CHILDREN_ALONE";
        if std::env::var_os(ALONE).is_some() {
            return true;
        }
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", test, "--nocapture", "--test-threads=1"])
            .env(ALONE, "1")
            .stdin(Stdio::null())
            .stderr(stderr)
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        let passed = output.status.success() && text.contains("1 passed");
        assert!(passed, "{}: {text}", output.status);
        false
    }

    /// Make `path` a program that is this script. Another process writes it, so that no child
    /// of a test beside this one holds it open for writing while it is started.
    pub(crate) fn program(path: &std::path::Path, script: &str) {
        let mut writer = Command::new("/bin/sh")
            .args(["-c", "cat > \"$1\" && chmod 700 \"$1\"", "sh"])
            .arg(path)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = writer.stdin.take().unwrap();
        stdin.write_all(script.as_bytes()).unwrap();
        drop(stdin);
        assert!(writer.wait().unwrap().success());
    }

    /// A child of fixed answers. After the last one it has exited.
    struct Fake {
        waits: VecDeque<io::Result<Option<ExitStatus>>>,
        kills: VecDeque<io::Result<()>>,
        killed: Arc<AtomicUsize>,
    }

    impl Awaited for Fake {
        fn try_wait(&mut self) -> io::Result<Option<ExitStatus>> {
            let gone = Ok(Some(ExitStatus::from_raw(9)));
            self.waits.pop_front().unwrap_or(gone)
        }
        fn kill(&mut self) -> io::Result<()> {
            self.killed.fetch_add(1, Ordering::SeqCst);
            self.kills.pop_front().unwrap_or(Ok(()))
        }
        /// Only a shared child is waited for like this, without a limit.
        fn wait(&mut self) -> io::Result<ExitStatus> {
            self.try_wait().map(|status| status.expect("an exit"))
        }
    }

    fn denied() -> io::Error {
        io::ErrorKind::PermissionDenied.into()
    }

    fn own(children: &Children, fake: Fake) -> Owned {
        let mut state = children.state();
        state.made.push((Kind::Store, None));
        Owned {
            child: Box::new(fake),
            id: 1,
            stdout: None,
            stderr: None,
            shared: state.shared,
            index: state.made.len() - 1,
            children: children.clone(),
        }
    }

    /// Runs on, and two signals to it fail. With it, how many were sent.
    pub(crate) fn stubborn(children: &Children) -> (Owned, Arc<AtomicUsize>) {
        let killed = Arc::new(AtomicUsize::new(0));
        let fake = Fake {
            waits: (0..4).map(|_| Ok(None)).collect(),
            kills: [Err(denied()), Err(denied())].into(),
            killed: killed.clone(),
        };
        (own(children, fake), killed)
    }

    pub(crate) fn is_shared(children: &Children) -> bool {
        children.state().shared
    }

    /// Outside the log reads: one signal, one wait, and the first error of either. In them: on
    /// until it is reaped.
    #[test]
    fn only_a_shared_child_is_let_go_at_an_error() {
        let children = Children::shared();
        let (mut child, killed) = stubborn(&children);
        let error = child.end().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        drop(child);
        assert_eq!(killed.load(Ordering::SeqCst), 1);
        let fake = Fake {
            waits: [Err(denied()), Ok(None)].into(),
            kills: VecDeque::new(),
            killed: killed.clone(),
        };
        let mut child = own(&children, fake);
        assert!(child.end().is_err());
        drop(child);
        assert_eq!(killed.load(Ordering::SeqCst), 2);
        assert!(!children.state().flagged);

        let children = Children::default();
        let (mut child, killed) = stubborn(&children);
        let error = child.end().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(killed.load(Ordering::SeqCst), 3);
        let state = children.state();
        assert!(state.flagged && state.made[0].1.is_some());
    }

    /// Nobody reads the terminal: what is told is lost, and the child is not.
    #[test]
    fn a_broken_terminal_does_not_end_the_waiting() {
        let name = "children::tests::a_broken_terminal_does_not_end_the_waiting";
        let (reader, writer) = io::pipe().unwrap();
        drop(reader);
        if !alone(name, writer.into()) {
            return;
        }
        assert!(
            writeln!(io::stderr(), "a test").is_err(),
            "it is not broken"
        );
        let children = Children::default();
        drop(stubborn(&children).0);
        let mut child = shell(&children, Kind::Store, "trap '' TERM; exec sleep 20");
        let limit = Duration::ZERO;
        let (status, error) = end(&mut *child.child, limit, |what| children.flag(what));
        assert!(status.is_some() && error.is_none());
        drop(child);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.spawn_blocking(|| std::thread::sleep(Duration::from_millis(200)));
        children.shut_down(runtime, Duration::from_millis(20));
        let state = children.state();
        assert!(state.flagged && state.made.iter().all(|made| made.1.is_some()));
    }

    fn ended(
        waits: Vec<io::Result<Option<ExitStatus>>>,
        kills: Vec<io::Result<()>>,
        limit: Duration,
    ) -> (Option<ExitStatus>, Option<io::Error>, usize, usize) {
        let (flags, killed) = (RefCell::new(0), Arc::new(AtomicUsize::new(0)));
        let mut fake = Fake {
            waits: waits.into(),
            kills: kills.into(),
            killed: killed.clone(),
        };
        let (status, error) = end(&mut fake, limit, |_| *flags.borrow_mut() += 1);
        let killed = killed.load(Ordering::SeqCst);
        (status, error, killed, flags.into_inner())
    }

    const LONG: Duration = Duration::from_secs(60);

    #[test]
    fn a_signal_is_no_end_and_an_error_is_never_forgotten() {
        // Killed once, and waited for until it is gone.
        let (status, error, kills, flags) = ended(vec![Ok(None), Ok(None), Ok(None)], vec![], LONG);
        assert!(status.is_some() && error.is_none());
        assert_eq!((kills, flags), (1, 0));
        // It had exited: no signal is sent.
        let (status, error, kills, flags) = ended(vec![], vec![], LONG);
        assert!(status.is_some() && error.is_none());
        assert_eq!((kills, flags), (0, 0));
        // The signal fails twice. It is still waited for, and the error stays.
        let (status, error, kills, flags) = ended(
            vec![Ok(None), Ok(None), Ok(None), Ok(None)],
            vec![Err(denied()), Err(denied())],
            LONG,
        );
        assert!(status.is_some() && error.is_some());
        assert_eq!((kills, flags), (3, 1));
        // Waiting fails once.
        let (status, error, _, flags) = ended(vec![Ok(None), Err(denied())], vec![], LONG);
        assert!(status.is_some() && error.is_some());
        assert_eq!(flags, 1);
        // No such child: no status, whatever was sent.
        let lost = io::Error::from_raw_os_error(ECHILD);
        let (status, error, kills, flags) = ended(vec![Ok(None), Err(lost)], vec![], LONG);
        assert!(status.is_none() && error.is_some());
        assert_eq!((kills, flags), (1, 1));
    }

    #[test]
    fn a_limit_is_told_and_does_not_end_the_waiting() {
        let waits = || (0..20).map(|_| Ok(None)).collect();
        let (status, error, kills, flags) = ended(waits(), vec![], Duration::from_millis(20));
        assert!(status.is_some() && error.is_none());
        assert_eq!((kills, flags), (1, 1));
    }

    /// An inert shell, which ends by itself.
    fn shell(children: &Children, kind: Kind, script: &str) -> Owned {
        let mut command = Command::new("/bin/sh");
        let command = command.args(["-c", script]).stdin(Stdio::null());
        children.spawn(kind, command).unwrap()
    }

    fn of(children: &Children, kind: &str) -> Json {
        children.receipt("loki", "failed")["children"][kind].clone()
    }

    #[test]
    fn the_account_says_how_every_child_ended() {
        let children = Children::default();
        let mut exits = shell(&children, Kind::Observe, "exit 137");
        while exits.try_wait().unwrap().is_none() {
            std::thread::sleep(Duration::from_millis(5));
        }
        let mut store = shell(&children, Kind::Store, "exec sleep 20");
        assert!(store.try_wait().unwrap().is_none());
        assert_eq!(store.end().unwrap().signal(), Some(9));
        // Again, and by dropping it: nothing more happens.
        assert_eq!(store.end().unwrap().signal(), Some(9));
        drop(store);
        drop(shell(&children, Kind::Tool, "exec sleep 20"));
        children.close();
        assert!(!children.clean(), "descendants were not looked for");
        children.no_descendants();
        assert!(children.clean());
        let one = |ended: &str| json!({"started": 1, "reaped": 1, "ended": [ended]});
        let expected = json!({"version": 1, "store": "loki", "outcome": "passed",
            "closed": true, "flagged": false, "descendants": "gone", "children": {
            "observe": one("exit 137"), "store": one("signal 9"), "tool": one("signal 9")}});
        assert_eq!(children.receipt("loki", "passed"), expected);
        children.flag("a test");
        assert!(!children.clean());
    }

    #[test]
    fn what_is_open_or_forgotten_is_not_clean() {
        let children = Children::default();
        children.close();
        assert!(children.clean(), "nothing was started");
        let children = Children::default();
        drop(shell(&children, Kind::Tool, "exit 0"));
        assert!(!children.clean(), "more could start");
        // It exits, but nobody has waited for it.
        std::mem::forget(shell(&children, Kind::Tool, "exit 0"));
        children.close();
        assert!(!children.clean());
        let tool = of(&children, "tool");
        assert_eq!((&tool["started"], &tool["reaped"]), (&json!(2), &json!(1)));
    }

    #[test]
    fn evidence_about_descendants_is_of_what_was_started_before() {
        let children = Children::default();
        children.no_descendants();
        drop(shell(&children, Kind::Store, "exit 0"));
        children.close();
        assert!(!children.clean());
        assert_eq!(
            children.receipt("loki", "failed")["descendants"],
            "unverified"
        );
    }

    #[test]
    fn nothing_starts_after_closing() {
        let children = Children::default();
        let starting: Vec<_> = (0..4)
            .map(|_| {
                let children = children.clone();
                std::thread::spawn(move || {
                    let (mut started, began) = (0, Instant::now());
                    while let Ok(child) =
                        children.spawn(Kind::Tool, &mut Command::new("/usr/bin/true"))
                    {
                        started += 1;
                        drop(child);
                        assert!(began.elapsed() < LONG / 4, "it goes on");
                    }
                    started
                })
            })
            .collect();
        std::thread::sleep(Duration::from_millis(100));
        children.close();
        let counted = of(&children, "tool")["started"].clone();
        let started: usize = starting.into_iter().map(|t| t.join().unwrap()).sum();
        assert!(started > 0);
        assert_eq!(counted, started, "one started after closing");
        assert_eq!(of(&children, "tool")["reaped"], started);
        assert!(children.clean());
    }

    /// A helper outlives the limit: it is told, and still waited for and reaped.
    #[test]
    fn helpers_are_waited_for_beyond_their_limit() {
        for (limit, clean) in [(LONG, true), (Duration::from_millis(50), false)] {
            let children = Children::default();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let (helper, (started, starts)) = (children.clone(), channel());
            runtime.spawn_blocking(move || {
                let mut child = shell(&helper, Kind::Tool, "sleep 0.5");
                started.send(()).unwrap();
                while child.try_wait().unwrap().is_none() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                let refused = helper.spawn(Kind::Tool, &mut Command::new("/usr/bin/true"));
                assert!(refused.is_err());
            });
            starts.recv().unwrap();
            children.shut_down(runtime, limit);
            let tool = of(&children, "tool");
            assert_eq!(tool["ended"], json!(["exit 0"]));
            assert_eq!((children.clean(), &tool["started"]), (clean, &json!(1)));
        }
    }
}
