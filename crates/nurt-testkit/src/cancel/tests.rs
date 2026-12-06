use std::hash::{BuildHasher as _, RandomState};
use std::io;
use std::net::SocketAddr;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;
use tokio::sync::mpsc;

use super::{Ended, MEASURED, POINTS, TRIES, at_every_point, at_every_wait};

/// How long each of a test operation's waits takes.
const STEP: Duration = Duration::from_millis(1);

/// How long a run on the real clock may take, far more than any here needs.
const WITHIN: Duration = Duration::from_mins(1);

/// The bytes of each answer an [`Echo`] sends.
const ANSWER: usize = 4;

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

/// An echo server off the harness's runtimes, as a database's is, which answers each byte with
/// [`ANSWER`] of it, sent in from one to `most` pieces, [`STEP`] of the real clock apart.
struct Echo {
    address: SocketAddr,
    /// Serves the echo, until it is dropped.
    _runtime: Runtime,
}

impl Echo {
    fn new(most: usize) -> Self {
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
                        if answer(&mut served, byte, most).await.is_err() {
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

/// Sends [`ANSWER`] of `byte` on `served`, in a random number of pieces from one to `most`: a byte
/// each but the last, which holds the rest.
async fn answer(served: &mut TcpStream, byte: u8, most: usize) -> io::Result<()> {
    let drawn = usize::try_from(RandomState::new().hash_one(byte)).unwrap();
    let pieces = 1 + drawn % most;
    for _ in 1..pieces {
        served.write_u8(byte).await?;
        tokio::time::sleep(STEP).await;
    }
    served.write_all(&[byte; ANSWER][pieces - 1..]).await
}

/// A request to an [`Echo`], and where the pieces of its answer go.
type Request = (u8, mpsc::UnboundedSender<Vec<u8>>);

/// A client of an [`Echo`] whose connection is a task it spawns, as a database client's is: a call
/// hands its byte to the task, which can send it only once the call has waited, and hands on each
/// piece of the answer as it reads it, so the call waits once for each piece read apart.
struct Client {
    requests: mpsc::UnboundedSender<Request>,
    /// The bytes of answers whose call was dropped before it took them.
    unheard: Arc<Mutex<Vec<u8>>>,
}

impl Client {
    async fn connect(server: &Echo) -> Self {
        let mut stream = TcpStream::connect(server.address).await.unwrap();
        let (requests, mut requested) = mpsc::unbounded_channel::<Request>();
        let unheard = Arc::new(Mutex::new(Vec::new()));
        let dropped = Arc::clone(&unheard);
        tokio::spawn(async move {
            while let Some((byte, pieces)) = requested.recv().await {
                stream.write_u8(byte).await.unwrap();
                let mut read = 0;
                while read < ANSWER {
                    let mut piece = [0; ANSWER];
                    let got = stream.read(&mut piece[..ANSWER - read]).await.unwrap();
                    assert_ne!(got, 0, "the server hung up");
                    read += got;
                    if let Err(unsent) = pieces.send(piece[..got].to_vec()) {
                        dropped.lock().extend(unsent.0);
                    }
                }
            }
        });
        Self { requests, unheard }
    }

    /// Has the server echo `byte`.
    async fn echo(&self, byte: u8) -> u8 {
        let (pieces, mut answer) = mpsc::unbounded_channel();
        self.requests.send((byte, pieces)).unwrap();
        let mut heard = Vec::new();
        while heard.len() < ANSWER {
            heard.extend(answer.recv().await.unwrap());
        }
        assert_eq!(heard, [byte; ANSWER]);
        byte
    }
}

/// The waits `seen` says were cut, in the order they were.
fn cut(seen: &[Ended<impl Sized>]) -> Vec<usize> {
    let mut cut = Vec::new();
    for ended in seen {
        if let Ended::Cancelled { at } = ended {
            cut.push(*at);
        }
    }
    cut
}

#[test]
fn an_operation_on_the_real_clock_is_measured_then_cut_at_each_of_its_waits() {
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
            (Ended::Returned(3), 3),
            (Ended::Returned(3), 3),
            (Ended::Cancelled { at: 1 }, 1),
            (Ended::Cancelled { at: 2 }, 2),
            (Ended::Cancelled { at: 3 }, 3),
        ]
    );
}

#[test]
fn an_operation_whose_answers_come_in_pieces_is_cut_at_each_wait_a_run_reaches() {
    let server = Echo::new(ANSWER);
    let seen = Mutex::new(Vec::new());
    let points = at_every_wait(
        WITHIN,
        async || Client::connect(&server).await,
        async |client: &mut Client| {
            [
                client.echo(1).await,
                client.echo(2).await,
                client.echo(3).await,
            ]
        },
        async |_: &mut Client, ended: Ended<[u8; 3]>| seen.lock().push(ended),
    );
    let seen = seen.into_inner();
    // Each answer is waited for at least once, so every run waits at least three times.
    assert!(points >= 3, "cut at {points} waits");
    assert_eq!(cut(&seen), (1..=points).collect::<Vec<_>>());
    let returned = seen.len() - points;
    assert!(returned >= MEASURED);
    for ended in &seen {
        assert!(
            matches!(ended, Ended::Cancelled { .. } | Ended::Returned([1, 2, 3])),
            "{ended:?}"
        );
    }
    println!(
        "cut at {points} waits; {} reruns returned before their cut",
        returned - MEASURED
    );
}

#[test]
fn a_check_on_the_real_clock_finds_the_object_as_the_dropped_call_left_it() {
    let server = Echo::new(1);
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
                vec![1; ANSWER]
            };
            assert_eq!(*client.unheard.lock(), unheard);
        },
    );
    assert_eq!(points, 1);
}

#[test]
fn a_rerun_that_returns_before_its_cut_is_checked_as_returned_and_made_again() {
    let runs = AtomicUsize::new(0);
    let seen = Mutex::new(Vec::new());
    let points = at_every_wait(
        WITHIN,
        async || runs.fetch_add(1, Ordering::SeqCst),
        async |run: &mut usize| {
            tokio::time::sleep(STEP).await;
            // The measured runs, and the odd runs after them, wait twice.
            if *run < MEASURED || *run % 2 == 1 {
                tokio::time::sleep(STEP).await;
            }
            *run
        },
        async |run: &mut usize, ended: Ended<usize>| seen.lock().push((*run, ended)),
    );
    assert_eq!(points, 2);
    assert_eq!(
        *seen.lock(),
        [
            (0, Ended::Returned(0)),
            (1, Ended::Returned(1)),
            (2, Ended::Returned(2)),
            (3, Ended::Cancelled { at: 1 }),
            (4, Ended::Returned(4)),
            (5, Ended::Cancelled { at: 2 }),
        ]
    );
}

#[test]
fn waits_above_the_first_are_cut_while_a_run_reaches_them() {
    let runs = AtomicUsize::new(0);
    let seen = Mutex::new(Vec::new());
    let points = at_every_wait(
        WITHIN,
        async || runs.fetch_add(1, Ordering::SeqCst),
        async |run: &mut usize| {
            // The measured runs wait once, three and three times, and those after them twice.
            let waits = match *run {
                0 => 1,
                1 | 2 => 3,
                _ => 2,
            };
            for _ in 0..waits {
                tokio::time::sleep(STEP).await;
            }
        },
        async |_: &mut usize, ended: Ended<()>| seen.lock().push(ended),
    );
    assert_eq!(points, 2);
    let seen = seen.into_inner();
    assert_eq!(cut(&seen), [1, 2]);
    assert_eq!(
        seen.len(),
        MEASURED + 2 + TRIES,
        "wait 3 was tried {TRIES} times"
    );
}

#[test]
fn an_operation_that_waits_less_after_the_measured_runs_is_cut_at_each_wait_it_still_reaches() {
    let runs = AtomicUsize::new(0);
    let seen = Mutex::new(Vec::new());
    let points = at_every_wait(
        WITHIN,
        async || runs.fetch_add(1, Ordering::SeqCst),
        async |run: &mut usize| {
            // The measured runs wait six times, as on a cold server, and those after them four.
            let waits = if *run < MEASURED { 6 } else { 4 };
            for _ in 0..waits {
                tokio::time::sleep(STEP).await;
            }
        },
        async |_: &mut usize, ended: Ended<()>| seen.lock().push(ended),
    );
    assert_eq!(points, 4);
    let seen = seen.into_inner();
    assert_eq!(cut(&seen), [1, 2, 3, 4]);
    assert_eq!(
        seen.len(),
        MEASURED + 4 + TRIES,
        "wait 5 was tried {TRIES} times"
    );
}

#[test]
#[should_panic(expected = "reached wait 1")]
fn an_operation_whose_runs_after_the_measured_never_wait_fails_rather_than_cut_nothing() {
    let runs = AtomicUsize::new(0);
    at_every_wait(
        WITHIN,
        async || runs.fetch_add(1, Ordering::SeqCst),
        async |run: &mut usize| {
            // Of all the runs, only the second and third wait.
            if *run == 1 || *run == 2 {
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
