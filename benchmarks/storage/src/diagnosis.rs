//! How far one exchange with a store got, for the log read trial's failure messages (issue
//! #86). It changes no result, error or deadline, and it is a no-op outside [`watch`].
//!
//! It holds only fixed words and numbers. Nothing of a reply is kept or copied: a refusal's
//! body, which the adapter already has, is only searched, and only at its start, for a few
//! known phrases.

use std::{cell::Cell, fmt, future::Future, rc::Rc};

/// The most of a refusal's body that is searched.
const SCANNED: usize = 1024;

/// Phrases that may name a cause, each with the word that stands for it. They are from
/// memory of the pinned stores' sources and not checked against their binaries, so another
/// reply is `unrecognized` and that says nothing about it.
const PHRASES: [(&str, &str); 6] = [
    ("request timed out", "request-timed-out"),
    ("context deadline exceeded", "context-deadline"),
    ("context canceled", "context-canceled"),
    ("cancelled by the client", "client-cancelled"),
    ("larger than max", "message-too-large"),
    ("TIMEOUT_EXCEEDED", "clickhouse-timeout-exceeded"),
];

/// What ended an exchange on this side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Local {
    Connect,
    /// The request or the reply's head was lost.
    Transport,
    /// The reply's body broke off.
    Body,
    /// The reply's body is longer than the adapter takes.
    BodyOverLimit,
    /// The adapter's own timer.
    Deadline,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Exchange {
    /// The request was handed to the connection.
    pub sent: bool,
    /// The HTTP status that arrived, whatever became of the body.
    pub status: Option<u16>,
    /// ClickHouse's exception code.
    pub code: Option<u32>,
    pub local: Option<Local>,
    /// The length of a body that arrived whole.
    pub body_bytes: Option<usize>,
    /// Only for a reply that was not a success.
    pub says: Option<&'static str>,
}

impl Local {
    /// Why a length-limited body did not arrive.
    pub fn of_body(error: &(dyn std::error::Error + 'static)) -> Local {
        match error.is::<http_body_util::LengthLimitError>() {
            true => Local::BodyOverLimit,
            false => Local::Body,
        }
    }
}

impl Exchange {
    /// A whole body has arrived. A success's body holds rows, so it is never searched.
    pub fn body(&mut self, success: bool, body: &[u8]) {
        self.body_bytes = Some(body.len());
        if success {
            return;
        }
        let head = &body[..body.len().min(SCANNED)];
        let holds = |phrase: &str| head.windows(phrase.len()).any(|w| w == phrase.as_bytes());
        let found = PHRASES.iter().find(|(phrase, _)| holds(phrase));
        self.says = Some(match found {
            Some((_, word)) => word,
            None if body.is_empty() => "nothing",
            None => "unrecognized",
        });
    }
}

impl fmt::Display for Exchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fn or_dash(value: Option<impl fmt::Display>) -> String {
            value.map_or("-".into(), |value| value.to_string())
        }
        let local = self.local.map(|local| format!("{local:?}"));
        write!(
            f,
            "sent={} status={} code={} local={} body_bytes={} says={}",
            self.sent,
            or_dash(self.status),
            or_dash(self.code),
            or_dash(local),
            or_dash(self.body_bytes),
            or_dash(self.says),
        )
    }
}

tokio::task_local! {
    static SLOT: Rc<Cell<Exchange>>;
}

/// Run `work`, and leave in `slot` what its latest exchange got to, also if it is not
/// finished.
pub(crate) async fn watch<F: Future>(slot: Rc<Cell<Exchange>>, work: F) -> F::Output {
    slot.set(Exchange::default());
    SLOT.scope(slot, work).await
}

/// A new exchange starts: nothing of an earlier one in the same watch is its own. An
/// adapter calls this before it waits for anything.
pub(crate) fn begin() {
    note(|exchange| *exchange = Exchange::default());
}

/// Add to the exchange that is being watched, if one is.
pub(crate) fn note(add: impl FnOnce(&mut Exchange)) {
    let _ = SLOT.try_with(|slot| {
        let mut exchange = slot.get();
        add(&mut exchange);
        slot.set(exchange);
    });
}
