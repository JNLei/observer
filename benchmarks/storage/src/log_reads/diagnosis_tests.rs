//! What a failed lookup says about its reads, over invented stores on a Unix socket and a
//! loopback port in this process. No store runs, so nothing here is about what one sends.

use super::tests::{range, Scratch, START};
use super::*;
use crate::clickhouse::Pool;
use crate::contract::Call;
use crate::diagnosis::{Exchange, Local};
use crate::loki::{exchange, Loki};
use std::cell::RefCell;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::LocalSet,
};

const SECRET: &str = "SECRET-token-9f2c";
const EMPTY: &str = r#"{"status":"success","data":{"resultType":"streams","result":[]}}"#;

/// What an invented store does with one request.
#[derive(Clone)]
enum Answer {
    /// These bytes, then it hangs up.
    Say(Vec<u8>),
    /// These bytes, then nothing, with the connection left open.
    Stall(Vec<u8>),
}

fn head(status: u16, headers: &str, length: usize) -> Vec<u8> {
    format!("HTTP/1.1 {status} x\r\n{headers}content-length: {length}\r\n\r\n").into_bytes()
}

fn reply(status: u16, body: &str) -> Answer {
    let headers = format!("x-secret: {SECRET}\r\n");
    let mut bytes = head(status, &headers, body.len());
    bytes.extend_from_slice(body.as_bytes());
    Answer::Say(bytes)
}

/// Serve one connection as `answer` says, and return the request's head.
async fn serve(
    mut stream: impl AsyncReadExt + AsyncWriteExt + Unpin,
    answer: Answer,
    seen: Rc<RefCell<Vec<String>>>,
) {
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => request.extend_from_slice(&chunk[..n]),
        }
    }
    seen.borrow_mut()
        .push(String::from_utf8_lossy(&request).into_owned());
    match answer {
        Answer::Say(bytes) => {
            let _ = stream.write_all(&bytes).await;
            let _ = stream.shutdown().await;
        }
        Answer::Stall(bytes) => {
            let _ = stream.write_all(&bytes).await;
            std::future::pending::<()>().await;
        }
    }
}

/// A store at a socket in `directory` that answers in turn. Needs a `LocalSet`.
fn store(directory: &Path, answers: Vec<Answer>) -> (PathBuf, Rc<RefCell<Vec<String>>>) {
    let socket = directory.join("fake");
    let listener = UnixListener::bind(&socket).unwrap();
    let seen = Rc::new(RefCell::new(Vec::new()));
    let requests = seen.clone();
    spawn_local(async move {
        let mut connections = JoinSet::new();
        for answer in answers {
            let (stream, _) = listener.accept().await.unwrap();
            connections.spawn_local(serve(stream, answer, requests.clone()));
        }
        while connections.join_next().await.is_some() {}
    });
    (socket, seen)
}

/// One exchange of the Loki adapter, watched.
async fn watched(socket: &Path) -> Exchange {
    let slot = Rc::new(Cell::new(Exchange::default()));
    let request = Request::builder()
        .uri(format!("/x?token={SECRET}"))
        .header("host", "localhost")
        .body(Full::<Bytes>::default())
        .unwrap();
    let _ = watch(slot.clone(), exchange(socket, request)).await;
    slot.get()
}

#[tokio::test]
async fn an_exchange_tells_a_status_from_a_local_failure() {
    let steps = async {
        let big = (16 << 20) + 1;
        let mut oversized = head(500, "", big);
        oversized.resize(oversized.len() + big, b's');
        let long = format!("{}request timed out {SECRET}", "x".repeat(4096));
        let cases = [
            (
                reply(504, &format!("request timed out, {SECRET}")),
                "sent=true status=504 code=- local=- body_bytes=36 says=request-timed-out",
            ),
            (
                reply(500, &format!("context deadline exceeded {SECRET}")),
                "sent=true status=500 code=- local=- body_bytes=43 says=context-deadline",
            ),
            (
                reply(500, SECRET),
                "sent=true status=500 code=- local=- body_bytes=17 says=unrecognized",
            ),
            (
                reply(503, ""),
                "sent=true status=503 code=- local=- body_bytes=0 says=nothing",
            ),
            // A known phrase beyond what is searched.
            (
                reply(500, &long),
                "sent=true status=500 code=- local=- body_bytes=4131 says=unrecognized",
            ),
            // A success is never searched.
            (
                reply(200, "request timed out"),
                "sent=true status=200 code=- local=- body_bytes=17 says=-",
            ),
            (
                Answer::Say(oversized),
                "sent=true status=500 code=- local=BodyOverLimit body_bytes=- says=-",
            ),
            (
                Answer::Say(head(504, "", 100)),
                "sent=true status=504 code=- local=Body body_bytes=- says=-",
            ),
            (
                Answer::Say(Vec::new()),
                "sent=true status=- code=- local=Transport body_bytes=- says=-",
            ),
            (
                Answer::Say(format!("{SECRET}\r\n\r\n").into_bytes()),
                "sent=true status=- code=- local=Transport body_bytes=- says=-",
            ),
        ];
        for (answer, expected) in cases {
            let scratch = Scratch::new();
            let (socket, _) = store(scratch.0.path(), vec![answer]);
            assert_eq!(watched(&socket).await.to_string(), expected);
        }
        let none = watched(Path::new("/nonexistent/socket")).await;
        assert_eq!(none.local, Some(Local::Connect));
        assert!(!none.sent && none.status.is_none());
    };
    LocalSet::new().run_until(steps).await;
}

/// ClickHouse's exception code is a number; its message and the password are not shown.
#[tokio::test]
async fn a_clickhouse_exchange_is_told_the_same_way() {
    let steps = async {
        let body = format!("Code: 159. DB::Exception: {SECRET} (TIMEOUT_EXCEEDED)");
        let mut timed = head(500, "X-ClickHouse-Exception-Code: 159\r\n", body.len());
        timed.extend_from_slice(body.as_bytes());
        for (answer, expected) in [
            (
                Answer::Say(timed),
                format!(
                    "sent=true status=500 code=159 local=- body_bytes={} \
                     says=clickhouse-timeout-exceeded",
                    body.len()
                ),
            ),
            // The adapter's own timer, before and after the status.
            (
                Answer::Stall(Vec::new()),
                "sent=true status=- code=- local=Deadline body_bytes=- says=-".into(),
            ),
            (
                Answer::Stall(head(200, "", 9)),
                "sent=true status=200 code=- local=Deadline body_bytes=- says=-".into(),
            ),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let at = listener.local_addr().unwrap();
            spawn_local(async move {
                let (stream, _) = listener.accept().await.unwrap();
                serve(stream, answer, Rc::default()).await;
            });
            let pool = Pool::new(at, "reader".into(), SECRET.into());
            let pool = pool.sibling(Duration::from_millis(200));
            let slot = Rc::new(Cell::new(Exchange::default()));
            let _ = watch(slot.clone(), pool.send(&[], Vec::new())).await;
            assert_eq!(slot.get().to_string(), expected);
        }
    };
    LocalSet::new().run_until(steps).await;
}

/// The reader over the Loki adapter: which read failed, as what, and what the store saw of
/// its limit. The error and the refusal are the ones there were before.
#[tokio::test]
async fn a_refused_lookup_says_which_read_failed() {
    let steps = async {
        let late = format!("request timed out {SECRET}");
        let stalled = Answer::Stall(head(200, "", 100));
        let silent = Answer::Stall(Vec::new());
        for (answers, refusal, read, result, says) in [
            (
                vec![reply(504, &late)],
                Refusal::StoreLimit,
                "Page",
                "TimedOut",
                "status=504 code=- local=- body_bytes=35 says=request-timed-out",
            ),
            (
                vec![reply(200, EMPTY), reply(504, &late)],
                Refusal::StoreLimit,
                "Epoch",
                "TimedOut",
                "status=504 code=- local=- body_bytes=35 says=request-timed-out",
            ),
            (
                vec![reply(200, EMPTY), reply(500, SECRET)],
                Refusal::Store,
                "Epoch",
                "Refused",
                "status=500 code=- local=- body_bytes=17 says=unrecognized",
            ),
            (
                vec![reply(200, EMPTY), Answer::Say(Vec::new())],
                Refusal::Store,
                "Epoch",
                "Indeterminate",
                "status=- code=- local=Transport body_bytes=- says=-",
            ),
            (
                vec![stalled],
                Refusal::Late,
                "Page",
                "pending",
                "status=200 code=- local=- body_bytes=- says=-",
            ),
            (
                vec![reply(200, EMPTY), silent],
                Refusal::Late,
                "Epoch",
                "pending",
                "status=- code=- local=- body_bytes=- says=-",
            ),
        ] {
            let scratch = Scratch::new();
            let root = &scratch.0;
            let answers = [vec![reply(200, EMPTY)], answers].concat();
            let reads = answers.len();
            let (socket, seen) = store(root.path(), answers);
            let adapter = Box::leak(Box::new(Loki::new(socket)));
            let claim = Claim::new(adapter, START, vec![run::tenant(run::ALPHA)]).await;
            let service = Service::start(claim.unwrap(), root).unwrap();
            let began = Instant::now();
            assert_eq!(range(root, START, 1).await, (503, json!({})));
            let took = began.elapsed();
            let (why, said) = service.why();
            let said = said.expect("a read");
            assert_eq!(why, Some(refusal), "{said}");
            let words: Vec<&str> = said.splitn(5, ' ').collect();
            let ms = |word: &str, name: &str| -> u128 {
                word.strip_prefix(name).unwrap().parse().unwrap()
            };
            assert!(ms(words[0], "lookup_ms=") <= took.as_millis(), "{said}");
            assert!(ms(words[2], "read_ms=") <= ms(words[0], "lookup_ms="));
            assert_eq!(words[1], format!("read={read}"), "{said}");
            assert_eq!(words[3], format!("result={result}"), "{said}");
            assert_eq!(words[4], format!("sent=true {says}"), "{said}");
            assert!(!said.contains(SECRET) && said.len() < 256, "{said}");
            if refusal == Refusal::Late {
                assert!(took >= ANSWER_TIME && took < Duration::from_secs(2));
            }
            // Every read of a lookup, but not the claim's, is given 600 ms.
            let seen = seen.borrow().clone();
            assert_eq!(seen.len(), reads);
            let limit = r#"x-loki-query-limits: {"maxquerytime":"600ms"}"#;
            let limited = |r: &String| r.to_lowercase().contains(limit);
            assert!(!limited(&seen[0]) && seen[1..].iter().all(limited));
            // The reader gave no diagnosis for a lookup that read nothing.
            let body = json!({"tenant": "none", "id": "a", "time_ns": 1}).to_string();
            super::tests::ask(root, "/draft/v1/logs/record", &body).await;
            assert_eq!(service.why(), (Some(Refusal::UnknownTenant), None));
        }
    };
    LocalSet::new().run_until(steps).await;
}

const NOTHING_SENT: &str = "sent=false status=- code=- local=- body_bytes=- says=-";

/// A failed first reply with a status, a phrase and a length, then a success: either is
/// what a second exchange in the same watch must not inherit.
fn earlier() -> [(Answer, &'static str); 2] {
    [
        (reply(504, "request timed out"), "says=request-timed-out"),
        (reply(200, EMPTY), "status=200"),
    ]
}

/// One watch may hold several exchanges, as when a control asks the store for every tenant.
/// What is told is the latest one's alone.
#[tokio::test]
async fn a_second_exchange_inherits_nothing_from_the_first() {
    let steps = async {
        let request = || {
            Request::builder()
                .uri("/x")
                .header("host", "localhost")
                .body(Full::<Bytes>::default())
                .unwrap()
        };
        for (first, said) in earlier() {
            for (second, expected) in [
                (
                    Some(Answer::Stall(Vec::new())),
                    "sent=true status=- code=- local=- body_bytes=- says=-",
                ),
                (
                    Some(Answer::Say(Vec::new())),
                    "sent=true status=- code=- local=Transport body_bytes=- says=-",
                ),
                (
                    None,
                    "sent=false status=- code=- local=Connect body_bytes=- says=-",
                ),
            ] {
                let (one, two) = (Scratch::new(), Scratch::new());
                let (first_at, _) = store(one.0.path(), vec![first.clone()]);
                let second_at = match second {
                    Some(answer) => store(two.0.path(), vec![answer]).0,
                    None => two.0.path().join("nobody"),
                };
                let slot = Rc::new(Cell::new(Exchange::default()));
                watch(slot.clone(), async {
                    exchange(&first_at, request()).await.unwrap();
                    assert!(slot.get().to_string().contains(said));
                    let second = exchange(&second_at, request());
                    let _ = timeout(Duration::from_millis(200), second).await;
                })
                .await;
                assert_eq!(slot.get().to_string(), expected);
            }
        }
    };
    LocalSet::new().run_until(steps).await;
}

/// A pool for an invented server that answers one request.
async fn invented(answer: Answer) -> Pool {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = listener.local_addr().unwrap();
    spawn_local(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve(stream, answer, Rc::default()).await;
    });
    Pool::new(at, "reader".into(), SECRET.into()).sibling(Duration::from_millis(200))
}

/// The same for ClickHouse, also while a call still waits for a connection slot.
#[tokio::test]
async fn a_second_clickhouse_exchange_inherits_nothing_either() {
    let steps = async {
        for (first, said) in earlier() {
            for (second, held, expected) in [
                (
                    Answer::Stall(Vec::new()),
                    false,
                    "sent=true status=- code=- local=Deadline body_bytes=- says=-",
                ),
                (
                    Answer::Say(Vec::new()),
                    false,
                    "sent=true status=- code=- local=Transport body_bytes=- says=-",
                ),
                (Answer::Say(Vec::new()), true, NOTHING_SENT),
            ] {
                let one = invented(first.clone()).await;
                let two = invented(second).await;
                let _slots = match held {
                    true => two.hold().await,
                    false => None,
                };
                let slot = Rc::new(Cell::new(Exchange::default()));
                watch(slot.clone(), async {
                    assert!(one.send(&[], Vec::new()).await.is_ok());
                    assert!(slot.get().to_string().contains(said));
                    let second = two.send(&[], Vec::new());
                    let _ = timeout(Duration::from_millis(500), second).await;
                })
                .await;
                assert_eq!(slot.get().to_string(), expected);
            }
        }
    };
    LocalSet::new().run_until(steps).await;
}

/// The Loki adapter's own timer, waited out at its real length: before and after a status.
#[tokio::test]
async fn the_loki_adapters_timer_is_told() {
    let steps = async {
        let (one, two) = (Scratch::new(), Scratch::new());
        let (silent, _) = store(one.0.path(), vec![Answer::Stall(Vec::new())]);
        let (stalled, _) = store(two.0.path(), vec![Answer::Stall(head(504, "", 9))]);
        let began = Instant::now();
        let (silent, stalled) = tokio::join!(watched(&silent), watched(&stalled));
        assert!(began.elapsed() >= Duration::from_secs(10));
        assert_eq!(
            silent.to_string(),
            "sent=true status=- code=- local=Deadline body_bytes=- says=-"
        );
        assert_eq!(
            stalled.to_string(),
            "sent=true status=504 code=- local=Deadline body_bytes=- says=-"
        );
    };
    LocalSet::new().run_until(steps).await;
}

/// Outside [`watch`] nothing is kept, and an adapter works as it did.
#[tokio::test]
async fn an_unwatched_call_keeps_nothing() {
    let steps = async {
        let scratch = Scratch::new();
        let (socket, _) = store(scratch.0.path(), vec![reply(504, SECRET)]);
        let adapter = Loki::new(socket);
        let tenant = run::tenant(run::ALPHA);
        let window = Window {
            start_ns: 1,
            end_ns: 2,
        };
        let found = adapter
            .time_range(Call::new(&tenant), Signal::Logs, window, 1)
            .await;
        assert_eq!(found, Err(StoreError::TimedOut));
    };
    LocalSet::new().run_until(steps).await;
}
