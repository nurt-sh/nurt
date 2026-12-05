use std::net::SocketAddr;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, oneshot};

use super::{Ended, POINTS, at_every_point, at_every_wait};

/// How long each of a test operation's waits takes.
const STEP: Duration = Duration::from_millis(1);

/// How long a run on the real clock may take, far more than any here needs.
const WITHIN: Duration = Duration::from_mins(1);

/// The steps a test operation has begun.
#[derive(Default)]
struct Steps(usize);

/// Begins three steps, waiting after each, and returns how many it began.
async fn three(steps: &mut Steps) -> usize {
    for _ in 0..3 {
        steps.0 += 1;
        tokio::time::sleep(STEP).await;
    }
    steps.0
}

#[test]
fn an_operation_is_run_to_its_end_then_cancelled_at_each_of_its_waits() {
    let seen = Mutex::new(Vec::new());
    let points = at_every_point(
        async || Steps::default(),
        async |steps: &mut Steps| three(steps).await,
        async |steps: &mut Steps, ended: Ended<usize>| seen.lock().push((ended, steps.0)),
    );
    assert_eq!(points, 3);
    assert_eq!(
        *seen.lock(),
        [
            (Ended::Returned(3), 3),
            (Ended::Cancelled { at: 1 }, 1),
            (Ended::Cancelled { at: 2 }, 2),
            (Ended::Cancelled { at: 3 }, 3),
        ]
    );
}

#[test]
fn a_check_uses_the_object_again_on_its_run_s_paused_clock() {
    at_every_point(
        async || Steps::default(),
        async |steps: &mut Steps| three(steps).await,
        async |steps: &mut Steps, _: Ended<usize>| {
            let begun = steps.0;
            let (paused, real) = (tokio::time::Instant::now(), std::time::Instant::now());
            tokio::time::sleep(Duration::from_mins(30)).await;
            assert!(paused.elapsed() >= Duration::from_mins(30));
            assert!(
                real.elapsed() < Duration::from_secs(60),
                "the clock is paused"
            );
            assert_eq!(three(steps).await, begun + 3);
        },
    );
}

#[test]
fn an_operation_waiting_as_often_as_the_harness_allows_is_cut_at_every_wait() {
    let points = at_every_point(
        async || (),
        async |(): &mut ()| {
            for _ in 0..POINTS {
                tokio::time::sleep(STEP).await;
            }
        },
        async |(): &mut (), _: Ended<()>| (),
    );
    assert_eq!(points, POINTS);
}

#[test]
fn each_run_s_tasks_end_with_its_runtime() {
    let live = Arc::new(());
    at_every_point(
        async || {
            let live = Arc::clone(&live);
            tokio::spawn(async move {
                std::future::pending::<()>().await;
                drop(live);
            });
            Steps::default()
        },
        async |steps: &mut Steps| three(steps).await,
        async |_: &mut Steps, _: Ended<usize>| (),
    );
    assert_eq!(
        Arc::strong_count(&live),
        1,
        "no run's task outlives its runtime"
    );
}

#[test]
#[should_panic(expected = "never waited")]
fn an_operation_that_never_waits_fails() {
    at_every_point(
        async || (),
        async |(): &mut ()| (),
        async |(): &mut (), _: Ended<()>| (),
    );
}

#[test]
#[should_panic(expected = "more than")]
fn an_operation_that_waits_more_than_the_harness_cuts_at_fails() {
    at_every_point(
        async || (),
        async |(): &mut ()| {
            for _ in 0..=POINTS {
                tokio::time::sleep(STEP).await;
            }
        },
        async |(): &mut (), _: Ended<()>| (),
    );
}

#[test]
#[should_panic(expected = "ran otherwise")]
fn an_operation_that_returns_before_its_cut_when_run_again_fails() {
    let runs = AtomicUsize::new(0);
    at_every_point(
        async || runs.fetch_add(1, Ordering::SeqCst),
        async |run: &mut usize| {
            // Only the first run waits.
            if *run == 0 {
                tokio::time::sleep(STEP).await;
            }
        },
        async |_: &mut usize, _: Ended<()>| (),
    );
}

#[test]
#[should_panic(expected = "cancelled at wait 2 of 3")]
fn a_failing_check_names_the_wait_it_checked() {
    at_every_point(
        async || Steps::default(),
        async |steps: &mut Steps| three(steps).await,
        async |_: &mut Steps, ended: Ended<usize>| assert_ne!(ended, Ended::Cancelled { at: 2 }),
    );
}

#[test]
#[should_panic(expected = "did not end")]
fn an_operation_that_never_ends_fails_at_its_run_s_bound() {
    at_every_point(
        async || (),
        async |(): &mut ()| std::future::pending::<()>().await,
        async |(): &mut (), _: Ended<()>| (),
    );
}

/// An echo server off the harness's runtimes, as a database's is, which answers each byte after
/// [`STEP`] of the real clock.
struct Echo {
    address: SocketAddr,
    /// Serves the echo, until it is dropped.
    _runtime: Runtime,
}

impl Echo {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
        let address = listener.local_addr().unwrap();
        runtime.spawn(async move {
            while let Ok((mut served, _)) = listener.accept().await {
                tokio::spawn(async move {
                    while let Ok(byte) = served.read_u8().await {
                        tokio::time::sleep(STEP).await;
                        if served.write_u8(byte).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Self {
            address,
            _runtime: runtime,
        }
    }
}

/// A request to an [`Echo`], and where its answer goes.
type Request = (u8, oneshot::Sender<u8>);

/// A client of an [`Echo`] whose connection is a task it spawns, as a database client's is: a call
/// hands its byte to the task and waits for the answer, which the task can send only once the call
/// has waited.
struct Client {
    requests: mpsc::UnboundedSender<Request>,
    /// The answers to calls dropped before they took them.
    unheard: Arc<Mutex<Vec<u8>>>,
}

impl Client {
    async fn connect(server: &Echo) -> Self {
        let mut stream = TcpStream::connect(server.address).await.unwrap();
        let (requests, mut requested) = mpsc::unbounded_channel::<Request>();
        let unheard = Arc::new(Mutex::new(Vec::new()));
        let dropped = Arc::clone(&unheard);
        tokio::spawn(async move {
            while let Some((byte, answer)) = requested.recv().await {
                stream.write_u8(byte).await.unwrap();
                if let Err(byte) = answer.send(stream.read_u8().await.unwrap()) {
                    dropped.lock().push(byte);
                }
            }
        });
        Self { requests, unheard }
    }

    /// Has the server echo `byte`.
    async fn echo(&self, byte: u8) -> u8 {
        let (answer, answered) = oneshot::channel();
        self.requests.send((byte, answer)).unwrap();
        answered.await.unwrap()
    }
}

#[test]
fn an_operation_on_the_real_clock_is_run_to_its_end_then_cut_at_each_of_its_waits() {
    let seen = Mutex::new(Vec::new());
    let points = at_every_wait(
        WITHIN,
        async || (Steps::default(), std::time::Instant::now()),
        async |(steps, _): &mut (Steps, std::time::Instant)| three(steps).await,
        async |(steps, made): &mut (Steps, std::time::Instant), ended: Ended<usize>| {
            if ended == Ended::Returned(3) {
                assert!(made.elapsed() >= 3 * STEP, "the clock is real");
            }
            seen.lock().push((ended, steps.0));
        },
    );
    assert_eq!(points, 3);
    assert_eq!(
        *seen.lock(),
        [
            (Ended::Returned(3), 3),
            (Ended::Cancelled { at: 1 }, 1),
            (Ended::Cancelled { at: 2 }, 2),
            (Ended::Cancelled { at: 3 }, 3),
        ]
    );
}

#[test]
fn an_operation_waiting_on_a_server_off_its_runtime_is_cut_at_each_of_its_waits() {
    let server = Echo::new();
    let seen = Mutex::new(Vec::new());
    let points = at_every_wait(
        WITHIN,
        async || Client::connect(&server).await,
        async |client: &mut Client| [client.echo(1).await, client.echo(2).await],
        async |_: &mut Client, ended: Ended<[u8; 2]>| seen.lock().push(ended),
    );
    assert_eq!(points, 2);
    assert_eq!(
        *seen.lock(),
        [
            Ended::Returned([1, 2]),
            Ended::Cancelled { at: 1 },
            Ended::Cancelled { at: 2 },
        ]
    );
}

#[test]
fn a_check_on_the_real_clock_finds_the_object_as_the_dropped_call_left_it() {
    let server = Echo::new();
    let points = at_every_wait(
        WITHIN,
        async || Client::connect(&server).await,
        async |client: &mut Client| client.echo(1).await,
        async |client: &mut Client, ended: Ended<u8>| {
            // The dropped call's request is still before the connection, which serves it first.
            assert_eq!(client.echo(2).await, 2);
            let unheard = if ended == Ended::Returned(1) {
                vec![]
            } else {
                vec![1]
            };
            assert_eq!(*client.unheard.lock(), unheard);
        },
    );
    assert_eq!(points, 1);
}

#[test]
#[should_panic(expected = "wait 2 of 2: the operation ran otherwise")]
fn an_operation_on_the_real_clock_that_returns_before_its_last_cut_when_run_again_fails() {
    let runs = AtomicUsize::new(0);
    at_every_wait(
        WITHIN,
        async || runs.fetch_add(1, Ordering::SeqCst),
        async |run: &mut usize| {
            tokio::time::sleep(STEP).await;
            // Only the first run waits twice.
            if *run == 0 {
                tokio::time::sleep(STEP).await;
            }
        },
        async |_: &mut usize, _: Ended<()>| (),
    );
}

#[test]
fn an_operation_on_the_real_clock_that_never_ends_fails_at_its_run_s_bound() {
    let within = Duration::from_millis(100);
    let began = std::time::Instant::now();
    let failed = panic::catch_unwind(AssertUnwindSafe(|| {
        at_every_wait(
            within,
            async || (),
            async |(): &mut ()| std::future::pending::<()>().await,
            async |(): &mut (), _: Ended<()>| (),
        )
    }));
    let failed = failed.expect_err("a run that never ends fails");
    let why = failed
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| failed.downcast_ref::<&str>().copied());
    assert!(
        why.is_some_and(|why| why.contains("did not end")),
        "{why:?}"
    );
    assert!(
        began.elapsed() >= within,
        "it failed on the real clock's bound"
    );
}
