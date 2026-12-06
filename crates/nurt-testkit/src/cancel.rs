//! Cancels a call at each point it waits, and checks what the call left.
//!
//! A caller drops a call part way, as a `select!` or a timeout does, and may then call the same
//! object again: what the dropped call changed before it waited must leave the object whole, or
//! leave it refusing as its contract says. [`at_every_point`] runs an operation once to its end,
//! counting the times it waits, and then once for each of them, dropping it there; after every
//! run, a check calls the object again and holds it to its model.
//!
//! Each run builds afresh on a runtime of its own whose clock is paused, so runs are alike up to
//! where one is cut, and a run that never ends fails at the paused clock's bound rather than
//! hanging.
//!
//! [`at_every_wait`] does the same on the real clock, for an operation that waits on a peer off
//! its runtime, as a database client waits on its server. A paused clock jumps to its next timer
//! whenever its runtime has no task to run, so it fails such a run at its bound as soon as the run
//! waits for the peer. Each run's runtime is current-thread as well, which is all a database
//! client needs: a task the operation spawned, such as the client's connection, runs whenever the
//! operation waits, which is when the operation needs it. One thread also keeps the two polled in
//! the order the peer's answers come, where a multi-thread runtime would poll them side by side
//! and let runs wait less alike. The caller bounds each run on the real clock.
//!
//! Three things are not checked. A run that waits at other points than the first, with as many
//! waits, is cut somewhere else unseen, so an operation must wait alike on every run: no unbiased
//! `select!`, no watch with several waiters. A panic in a task the operation spawns is held by
//! its handle and never reaches the harness, so a spawned fake reports its own failures. A run
//! that blocks its thread is not bounded, since the bound is a timer, which fires only where the
//! run waits.
//!
//! On the real clock, runs are alike only as far as the peer answers alike: a server answers at
//! its own pace, faster once it has warmed up, and a socket brings an answer in one read or in
//! several, so one run waits more or fewer times than another, and the runs after the first few
//! may all wait fewer times than those did. [`at_every_wait`] therefore runs the operation to its
//! end [`MEASURED`] times, then cuts it at each wait from the first, up to the most any measured
//! run made, making and running it again, up to [`TRIES`] times a wait, until a run reaches that
//! wait; it stops at a wait no run reaches. A run that returns before that wait waited fewer
//! times, so each wait up to the fewest any run made, measured or not, is cut. The first wait must
//! be reached, or the harness fails. So, where [`at_every_point`] holds every run to the first:
//!
//! - A numbered wait is not the same point in every run: where one run's answer comes in two reads
//!   and another's in one, their later waits are at different points, so a point of the operation
//!   may be cut at more than one number, or at none.
//! - Waits above the fewest any run made may go uncut, and those of a run that waits more than
//!   every measured one do.
//! - A run that returns before the wait it is to be cut at is checked as returned, as the measured
//!   runs are, so `check` sees runs that returned besides those it cut.
//!
//! An operation that reaches its peer through a task it spawned, as a database client does, waits
//! at least once for each answer, since the task sends nothing until the operation waits; one that
//! writes to the socket itself may find the answer there already when its thread is slow, and wait
//! less often. The operation's own timers fire as the host's load lets them, where the paused clock
//! fires them in one order.

#[cfg(test)]
mod tests;

use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

/// The most times an operation may wait: one that waits more fails, since it would no longer be
/// cut at every point.
pub const POINTS: usize = 256;

/// How many runs [`at_every_wait`] runs to their end to count the waits to cut at.
pub const MEASURED: usize = 3;

/// How many runs [`at_every_wait`] makes, at most, to reach one wait.
pub const TRIES: usize = 20;

/// How long one run of an operation and its check may take on the paused clock.
const RUN: Duration = Duration::from_mins(60);

/// How a run of an operation ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Ended<T> {
    /// It returned this.
    Returned(T),
    /// It was dropped at one of its waits.
    Cancelled {
        /// Which wait, counting from one.
        at: usize,
    },
}

/// Runs `operation` on what `make` builds, to its end and then cut at each time it waits, has
/// `check` go on with what each run left, and returns how many waits it was cut at.
///
/// A wait is a poll of the operation that returns pending. Every run builds afresh with `make`,
/// on a current-thread runtime of its own whose clock is paused, and must wait as the first run
/// did up to where it is cut. `check` is told how the run ended, and uses the object as a caller
/// would after a call it dropped: it calls again, and asserts the object's model.
///
/// # Example
///
/// ```
/// use nurt_testkit::cancel::{Ended, at_every_point};
///
/// // A counter whose call yields between its two steps: cut there, it has taken one.
/// struct Counter(u32);
///
/// impl Counter {
///     async fn twice(&mut self) {
///         self.0 += 1;
///         tokio::task::yield_now().await;
///         self.0 += 1;
///     }
/// }
///
/// let points = at_every_point(
///     async || Counter(0),
///     async |counter: &mut Counter| counter.twice().await,
///     async |counter: &mut Counter, ended: Ended<()>| {
///         let taken = if ended == Ended::Returned(()) { 2 } else { 1 };
///         assert_eq!(counter.0, taken);
///         counter.twice().await;
///         assert_eq!(counter.0, taken + 2);
///     },
/// );
/// assert_eq!(points, 1);
/// ```
///
/// # Panics
///
/// Where it is called within a tokio runtime; where the operation never waits, waits more than
/// [`POINTS`] times, or returns before the wait it is cut at when run again; where a run and its
/// check take more than an hour of the paused clock; and where `check` panics. Each message names
/// the run it failed in.
pub fn at_every_point<S, T>(
    make: impl AsyncFnMut() -> S,
    operation: impl AsyncFnMut(&mut S) -> T,
    check: impl AsyncFnMut(&mut S, Ended<T>),
) -> usize {
    cut_at_each(Clock::Paused, make, operation, check)
}

/// Runs `operation` on what `make` builds, on the real clock, to its end [`MEASURED`] times and
/// then cut at each time it waits, has `check` go on with what each run left, and returns how many
/// waits it was cut at.
///
/// It is [`at_every_point`] for an operation that waits on a peer off its runtime, such as a
/// database server, and so waits more or fewer times from one run to the next. Every run builds
/// afresh with `make`, on a current-thread runtime of its own whose clock is real, and must end,
/// from `make` to the end of `check`, within `within`. A run's tasks end with its runtime, so
/// whatever spawns one, such as a database client, is built in `make`. A run that returns before
/// the wait it is to be cut at is checked as returned, and the next is made, up to [`TRIES`] runs a
/// wait; the [module](self) says which waits are cut.
///
/// # Example
///
/// ```
/// use std::time::Duration;
///
/// use nurt_testkit::cancel::{Ended, at_every_wait};
/// use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
/// use tokio::net::{TcpListener, TcpStream};
///
/// // A stream to an echo a task of the run serves, which the paused clock could cut as well; a
/// // server off the runtime, as a database is, is what needs the real one. A call cut while it
/// // waits for its echo leaves the echo to come.
/// let points = at_every_wait(
///     Duration::from_secs(10),
///     async || {
///         let listener = TcpListener::bind("127.0.0.1:0").await.expect("a loopback port");
///         let address = listener.local_addr().expect("a bound address");
///         let stream = TcpStream::connect(address).await.expect("a connection");
///         let (mut served, _) = listener.accept().await.expect("an accepted connection");
///         tokio::spawn(async move {
///             let (mut read, mut write) = served.split();
///             tokio::io::copy(&mut read, &mut write).await
///         });
///         stream
///     },
///     async |stream: &mut TcpStream| {
///         stream.write_u8(1).await.expect("a request");
///         stream.read_u8().await.expect("its echo")
///     },
///     async |stream: &mut TcpStream, ended: Ended<u8>| {
///         if let Ended::Cancelled { .. } = ended {
///             assert_eq!(stream.read_u8().await.expect("the dropped call's echo"), 1);
///         }
///         stream.write_u8(2).await.expect("a request");
///         assert_eq!(stream.read_u8().await.expect("its echo"), 2);
///     },
/// );
/// assert_eq!(points, 1);
/// ```
///
/// # Panics
///
/// Where it is called within a tokio runtime; where no measured run waits, or a run waits more
/// than [`POINTS`] times; where no run of [`TRIES`] reaches the first wait; where a run takes more
/// than `within` of the real clock; and where `check` panics. Each message names the run or the
/// wait it failed at.
pub fn at_every_wait<S, T>(
    within: Duration,
    mut make: impl AsyncFnMut() -> S,
    mut operation: impl AsyncFnMut(&mut S) -> T,
    mut check: impl AsyncFnMut(&mut S, Ended<T>),
) -> usize {
    let clock = Clock::Real { within };
    let mut measured = [0; MEASURED];
    for (index, waits) in measured.iter_mut().enumerate() {
        let point = format!("measured run {} of {MEASURED}", index + 1);
        *waits = on_its_own(clock, &point, async {
            let mut state = make().await;
            let (ended, waits) = run(operation(&mut state), None).await;
            check(&mut state, ended).await;
            waits
        });
    }
    let most = measured.iter().copied().max().unwrap_or_default();
    assert!(
        most > 0,
        "the operation never waited: no point to cut it at"
    );
    for at in 1..=most {
        let reached = (1..=TRIES).any(|attempt| {
            let point = format!("cancelled at wait {at}, run {attempt} of {TRIES}");
            on_its_own(clock, &point, async {
                let mut state = make().await;
                let (ended, _) = run(operation(&mut state), Some(at)).await;
                let reached = matches!(ended, Ended::Cancelled { .. });
                check(&mut state, ended).await;
                reached
            })
        });
        if !reached {
            // Each of these runs returned before wait `at`, so each wait up to the fewest any run
            // made is below it and was cut; the first must be cut even where a run never waits.
            assert!(
                at > 1,
                "no run of {TRIES} reached wait {at}, which must be cut: the measured runs \
                 waited {measured:?} times"
            );
            return at - 1;
        }
    }
    most
}

/// The clock of each run's runtime, and how long a run may take on it.
#[derive(Clone, Copy)]
enum Clock {
    /// Paused, for at most [`RUN`].
    Paused,
    /// Real, for at most `within`.
    Real { within: Duration },
}

/// Runs `operation` to its end and then cut at each time it waits, each run on a runtime of its
/// own keeping `clock`, with `check` after each; returns how many waits it was cut at.
fn cut_at_each<S, T>(
    clock: Clock,
    mut make: impl AsyncFnMut() -> S,
    mut operation: impl AsyncFnMut(&mut S) -> T,
    mut check: impl AsyncFnMut(&mut S, Ended<T>),
) -> usize {
    let points = on_its_own(clock, "run to its end", async {
        let mut state = make().await;
        let (ended, waits) = run(operation(&mut state), None).await;
        check(&mut state, ended).await;
        waits
    });
    assert!(
        points > 0,
        "the operation never waited: no point to cut it at"
    );
    for at in 1..=points {
        let point = format!("cancelled at wait {at} of {points}");
        on_its_own(clock, &point, async {
            let mut state = make().await;
            let (ended, waits) = run(operation(&mut state), Some(at)).await;
            assert!(
                matches!(ended, Ended::Cancelled { .. }),
                "the operation ran otherwise than its first run: it returned after {waits} waits"
            );
            check(&mut state, ended).await;
        });
    }
    points
}

/// Polls `operation` until it returns or, where `cut` names one, until that wait, then drops it;
/// returns how it ended and how many times it waited.
async fn run<T>(operation: impl Future<Output = T>, cut: Option<usize>) -> (Ended<T>, usize) {
    let mut operation = pin!(operation);
    let mut waits = 0;
    let ended = poll_fn(|context| match operation.as_mut().poll(context) {
        Poll::Ready(value) => Poll::Ready(Ended::Returned(value)),
        Poll::Pending => {
            waits += 1;
            assert!(
                waits <= POINTS,
                "the operation waited more than {POINTS} times"
            );
            if cut == Some(waits) {
                Poll::Ready(Ended::Cancelled { at: waits })
            } else {
                Poll::Pending
            }
        }
    })
    .await;
    (ended, waits)
}

/// Runs `work` on a current-thread runtime of its own keeping `clock`, within the time `clock`
/// gives a run; a panic in it is raised again prefixed with `point`.
fn on_its_own<F: Future>(clock: Clock, point: &str, work: F) -> F::Output {
    let (within, kept) = match clock {
        Clock::Paused => (RUN, "paused"),
        Clock::Real { within } => (within, "real"),
    };
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(matches!(clock, Clock::Paused))
        .build()
        .expect("a current-thread runtime builds");
    let ran = catch_unwind(AssertUnwindSafe(|| {
        runtime.block_on(async {
            tokio::time::timeout(within, work)
                .await
                .unwrap_or_else(|_| {
                    panic!("the run did not end within {within:?} of the {kept} clock")
                })
        })
    }));
    ran.unwrap_or_else(|panic| {
        let why = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied());
        match why {
            Some(why) => panic!("{point}: {why}"),
            None => resume_unwind(panic),
        }
    })
}
