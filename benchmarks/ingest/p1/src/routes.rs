//! Opt-in sink routes (`--routes`, which requires `--trust-stamps`): a mode per
//! tenant, signal and sequence range, optionally only for the first N requests
//! of each batch. No I/O and no clock.
//!
//! ```text
//! route add <id> <tenant|*> <logs|traces|*> <lo>-<hi|*> <always|first:N> <mode>
//! route del <id>    -> the removed route's final counts
//! route clear       -> the final snapshot
//! routes            -> {"routes":[{"id","spec","requests","batches"}],"unrouted":N,"overflow":N}
//! mode: ok | 503 | 400 | 429 | partial:<k> | delay:<ms> | commit_then_drop_reply
//!       | block | hang (registry only)
//! ```
//!
//! The range is `*` or `<lo>-<hi>`, inclusive, and is matched against the first
//! record's sequence. The first matching route wins, in insertion order; an
//! exhausted `first:N` falls through to the next route, then to the global mode.
//! `unrouted` counts requests that reached route choice and kept the global
//! mode. `overflow` counts refused 65th routes and requests whose batch could
//! not be tracked; any value above zero makes a trial invalid. Neither counter
//! is reset while the sink runs.
//!
//! Limits of this evidence:
//! - Routes and counts are in memory. A sink restart loses them.
//! - A hit is counted when the mode is chosen, not when a reply is delivered.
//! - `partial:<k>` rejects the first `min(k, n)` records of a request by
//!   position. `k >= n` is a synthetic all-rejected stress case, not a claim
//!   about OTLP partial acceptance.
//! - Without the attempt registry, hyper may drop a `delay` or `block` request
//!   on disconnect, so late commits are evidence only with the registry. Also
//!   without it, `block` keeps its old behaviour of answering 200 after an hour
//!   without storing.
//! - Only routed requests get a `google.rpc.Status` error body. Global modes and
//!   refusals made before routing keep their empty bodies.

use crate::sink::Mode;
use serde_json::{json, Value};
use std::collections::HashMap;

pub const MAX_ROUTES: usize = 64;
/// Batches tracked across all routes.
pub const MAX_BATCHES: usize = 10_000;
/// Longest route ID or tenant name, in bytes.
pub const MAX_NAME: usize = 64;
/// Largest `first:N` and `partial:<k>`.
pub const MAX_COUNT: u64 = 1_000_000;
pub const MAX_DELAY_MS: u64 = 3_600_000;

/// What a whole request is, from its trusted stamps. See `sink::route_identity`.
pub struct Identity {
    pub tenant: String,
    pub signal: &'static str,
    pub first_seq: u64,
    /// The `bench.record_id` prefix shared by every record.
    pub batch: String,
}

struct Route {
    id: String,
    spec: String,
    tenant: Option<String>,
    signal: Option<&'static str>,
    lo: u64,
    hi: u64,
    first: Option<u64>,
    mode: Mode,
    requests: u64,
    /// Requests this route took, per `(tenant, signal, batch)`.
    batches: HashMap<(String, &'static str, String), u64>,
}

impl Route {
    fn matches(&self, r: &Identity) -> bool {
        self.tenant.as_ref().is_none_or(|t| *t == r.tenant)
            && self.signal.is_none_or(|s| s == r.signal)
            && (self.lo..=self.hi).contains(&r.first_seq)
    }

    fn json(&self) -> Value {
        json!({
            "id": self.id,
            "spec": self.spec,
            "requests": self.requests,
            "batches": self.batches.len(),
        })
    }
}

#[derive(Default)]
pub struct Routes {
    routes: Vec<Route>,
    tracked: usize,
    unrouted: u64,
    overflow: u64,
}

/// Digits only: `u64::from_str` would also take a leading `+`.
fn number(s: &str, max: u64) -> Option<u64> {
    if !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok().filter(|n| (1..=max).contains(n))
}

fn mode(s: &str, registry: bool) -> Option<Mode> {
    Some(match s {
        "ok" => Mode::Ok,
        "503" => Mode::Serve503,
        "400" => Mode::Serve400,
        "429" => Mode::Serve429,
        "commit_then_drop_reply" => Mode::CommitThenDropReply,
        "block" => Mode::Block,
        "hang" if registry => Mode::Hang,
        _ => match s.split_once(':')? {
            ("partial", k) => Mode::PartialFirst(number(k, MAX_COUNT)?),
            ("delay", ms) => Mode::DelayMs(u32::try_from(number(ms, MAX_DELAY_MS)?).ok()?),
            _ => return None,
        },
    })
}

fn parse(args: &str, registry: bool) -> Option<Route> {
    let tokens: Vec<&str> = args.split_whitespace().collect();
    let [id, tenant, signal, range, limit, action] = tokens[..] else {
        return None;
    };
    if id.len() > MAX_NAME || tenant.len() > MAX_NAME {
        return None;
    }
    let signal = match signal {
        "*" => None,
        "logs" => Some("logs"),
        "traces" => Some("traces"),
        _ => return None,
    };
    let (lo, hi) = match range {
        "*" => (0, u64::MAX),
        _ => {
            let (lo, hi) = range.split_once('-')?;
            (number(lo, u64::MAX)?, number(hi, u64::MAX)?)
        }
    };
    if lo > hi {
        return None;
    }
    let first = match limit {
        "always" => None,
        _ => Some(number(limit.strip_prefix("first:")?, MAX_COUNT)?),
    };
    Some(Route {
        id: id.to_string(),
        spec: tokens[1..].join(" "),
        tenant: (tenant != "*").then(|| tenant.to_string()),
        signal,
        lo,
        hi,
        first,
        mode: mode(action, registry)?,
        requests: 0,
        batches: HashMap::new(),
    })
}

impl Routes {
    /// `args` is everything after `route add`. An error changes no route.
    pub fn add(&mut self, args: &str, registry: bool) -> Result<&str, String> {
        let route = parse(args, registry).ok_or("invalid route")?;
        if self.routes.iter().any(|r| r.id == route.id) {
            return Err(format!("route {} exists", route.id));
        }
        if self.routes.len() >= MAX_ROUTES {
            self.overflow += 1;
            return Err("route table full".to_string());
        }
        self.routes.push(route);
        Ok(&self.routes[self.routes.len() - 1].id)
    }

    pub fn del(&mut self, id: &str) -> Result<Value, String> {
        let at = self.routes.iter().position(|r| r.id == id);
        let route = self.routes.remove(at.ok_or("no such route")?);
        self.tracked -= route.batches.len();
        Ok(route.json())
    }

    pub fn clear(&mut self) -> Value {
        let last = self.json();
        self.routes.clear();
        self.tracked = 0;
        last
    }

    /// [`Routes::choose_named`] without the route's ID.
    #[cfg(test)]
    pub fn choose(&mut self, request: Option<&Identity>) -> Option<Mode> {
        self.choose_named(request).map(|(mode, _)| mode)
    }

    /// The mode and route ID for one request, counting the hit. `None` keeps the
    /// global mode; a request without a trusted identity (`request` is `None`)
    /// always does.
    pub fn choose_named(&mut self, request: Option<&Identity>) -> Option<(Mode, String)> {
        let chosen = request.and_then(|r| self.take(r));
        if chosen.is_none() {
            self.unrouted += 1;
        }
        chosen
    }

    fn take(&mut self, r: &Identity) -> Option<(Mode, String)> {
        let key = (r.tenant.clone(), r.signal, r.batch.clone());
        for route in self.routes.iter_mut().filter(|route| route.matches(r)) {
            let taken = route.batches.get(&key).copied();
            if route.first.is_some_and(|n| taken.unwrap_or(0) >= n) {
                continue;
            }
            if taken.is_none() && self.tracked >= MAX_BATCHES {
                self.overflow += 1;
                // An uncounted `first:N` would fault this batch for ever.
                if route.first.is_some() {
                    return None;
                }
            } else {
                self.tracked += usize::from(taken.is_none());
                route.batches.insert(key, taken.unwrap_or(0) + 1);
            }
            route.requests += 1;
            return Some((route.mode, route.id.clone()));
        }
        None
    }

    pub fn overflow(&self) -> u64 {
        self.overflow
    }

    pub fn json(&self) -> Value {
        json!({
            "routes": self.routes.iter().map(Route::json).collect::<Vec<_>>(),
            "unrouted": self.unrouted,
            "overflow": self.overflow,
        })
    }
}
