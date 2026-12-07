//! A connector placed in process, whose errors and panics reach the engine, and its panics the
//! process's panic hook, as a host keeps a connector's: scrubbed of the secrets it was sent,
//! shown, and bounded, causes included; and whose catalog and plans name nothing by one.

use std::any::Any;
use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::hash::{BuildHasher, RandomState};
use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe, PanicHookInfo};
use std::pin::{Pin, pin};
use std::sync::OnceLock;
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use nurt_connector::{
    BoxFuture, Capabilities, Catalog, CommitMeta, ConnectorError, Cursor, Destination,
    DestinationSession, DestinationWriter, OpenContext, OpenedSession, PartitionId, PartitionPlan,
    PartitionSink, ReadRequest, Receipt, Result, SegmentId, Source, StreamName, StreamState,
    TableChange, TableRef, WriteStats,
};

use crate::secrets::{Redactions, named_catalog, named_plan};

#[cfg(test)]
mod tests;

thread_local! {
    /// The guarded calls this thread is running the connector's code of, the innermost last.
    static POLLING: RefCell<Vec<Polling>> = const { RefCell::new(Vec::new()) };
}

/// Keys the hash a withheld panic's text is known by, drawn as the guard first runs: the panic
/// hook only reads it.
static KEY: OnceLock<RandomState> = OnceLock::new();

/// What holds of a guarded connector whenever it is called.
const HELD: &str = "a guarded connector is held until it is closed or dropped";

/// A guarded call whose connector's code is running: the secrets it was sent, and the last of
/// its panics the process's panic hook withheld.
struct Polling {
    redactions: Redactions,
    withheld: Option<Withheld>,
}

/// A panic the process's panic hook withheld: where its text lies, which the panic carries
/// unmoved to the guard that catches it, that text's keyed hash, and where it was raised.
#[derive(Clone)]
struct Withheld {
    address: usize,
    length: usize,
    digest: u64,
    at: String,
}

impl Withheld {
    /// What is kept of a withheld panic whose text is `text`, raised `at`; nothing before the
    /// key is drawn.
    fn new(text: &str, at: String) -> Option<Self> {
        Some(Self {
            address: text.as_ptr().addr(),
            length: text.len(),
            digest: KEY.get()?.hash_one(text),
            at,
        })
    }

    /// Whether `text` is this panic's: the text it carried, where it lay, not a copy of it nor
    /// another text put in its place.
    fn of(&self, text: &str) -> bool {
        let digest = KEY.get().map(|key| key.hash_one(text));
        text.as_ptr().addr() == self.address
            && text.len() == self.length
            && digest == Some(self.digest)
    }
}

/// `error` as the host keeps it: nothing `redactions` holds is in its message or any of its
/// causes, which are text from here on, and its code is kept whole or withheld as
/// `invalid_code`.
pub(crate) fn received(error: &ConnectorError, redactions: &Redactions) -> ConnectorError {
    error.received(&|text| redactions.scrubbed(text))
}

/// What `call` answers; should it panic as it is polled or dropped, the panic unwinds on with
/// nothing `redactions` holds in its message, which whatever catches it may show.
///
/// The first poll wraps the process's panic hook, unless the decoder's first use did
/// ([`nurt_wire::quiet_panics`]). A panic whose text holds a secret of a guarded call this thread
/// is running the connector's code of skips the hook, and is raised again here, scrubbed and
/// saying where it was raised, for the hook to show; any other reaches the hook installed before
/// as it was raised.
pub(crate) async fn unwound<F: Future>(call: F, redactions: &Redactions) -> F::Output {
    let mut call = Held {
        call: pin!(Some(call)),
        redactions,
        withheld: None,
    };
    poll_fn(|context| call.polled(context)).await
}

/// A guarded call's future, polled and dropped in a guarded scope.
struct Held<'a, F> {
    call: Pin<&'a mut Option<F>>,
    redactions: &'a Redactions,
    /// Kept from one poll to the next: a panic the connector caught may be raised again in a
    /// later one.
    withheld: Option<Withheld>,
}

impl<F: Future> Held<'_, F> {
    /// What the call answers, dropping it once it has.
    fn polled(&mut self, context: &mut Context<'_>) -> Poll<F::Output> {
        let Self {
            call,
            redactions,
            withheld,
        } = self;
        guarded(redactions, withheld, || {
            let polled = call.as_mut().as_pin_mut().map(|call| call.poll(context));
            let polled = polled.expect("a guarded call is polled only until it answers");
            if polled.is_ready() {
                call.set(None);
            }
            polled
        })
    }
}

impl<F> Drop for Held<'_, F> {
    fn drop(&mut self) {
        let Self {
            call,
            redactions,
            withheld,
        } = self;
        if call.is_some() {
            guarded(redactions, withheld, || call.set(None));
        }
    }
}

/// What `call`, the connector's code, answers, run for a guarded call sent `redactions` outside
/// its polls; should it panic, the panic is [`raised`] again.
fn asked<T>(redactions: &Redactions, call: impl FnOnce() -> T) -> T {
    guarded(redactions, &mut None, call)
}

/// What `call`, the connector's code, answers, run for a guarded call sent `redactions`, the last
/// of whose panics the hook withheld is `withheld`; should it panic, the panic is [`raised`]
/// again.
fn guarded<T>(
    redactions: &Redactions,
    withheld: &mut Option<Withheld>,
    call: impl FnOnce() -> T,
) -> T {
    KEY.get_or_init(RandomState::new);
    nurt_wire::quiet_panics(held_back);
    let polling = Polling {
        redactions: redactions.clone(),
        withheld: withheld.take(),
    };
    // A destructor may run as its thread ends, once the thread's own state is gone.
    let pushed = POLLING.try_with(|calls| calls.borrow_mut().push(polling));
    let answered = panic::catch_unwind(AssertUnwindSafe(call));
    if pushed.is_ok() {
        let popped = POLLING.with_borrow_mut(Vec::pop);
        *withheld = popped.and_then(|call| call.withheld);
    }
    answered.unwrap_or_else(|payload| raised(payload, redactions, withheld.as_ref()))
}

/// Raises a guarded call's panic again: scrubbed of what `redactions` holds where that changes
/// its text, which the process's panic hook was then not shown, saying where it was raised if
/// it is the panic `withheld`; as it was otherwise.
fn raised(payload: Box<dyn Any + Send>, redactions: &Redactions, withheld: Option<&Withheld>) -> ! {
    let Some(text) = said(payload.as_ref()).filter(|text| redactions.changes(text)) else {
        panic::resume_unwind(payload)
    };
    let at = withheld
        .filter(|withheld| withheld.of(text))
        .map(|withheld| &withheld.at);
    let text = match owned(payload) {
        Ok(text) => redactions.scrubbed(text),
        Err(payload) => panic::resume_unwind(payload),
    };
    match at {
        // A value may name a part of a path too.
        Some(at) => panic::panic_any(redactions.scrubbed(format!("{text} (panicked at {at})"))),
        None => panic::panic_any(text),
    }
}

/// Whether `info` is a panic the process's panic hook is not shown, one whose text scrubbing
/// with the secrets of any guarded call this thread is running the connector's code of changes:
/// each such call keeps where it was raised.
fn held_back(info: &PanicHookInfo<'_>) -> bool {
    let Some(text) = info.payload_as_str() else {
        return false;
    };
    // Copied out, so that no borrow is held while scrubbing.
    let sent: Vec<Redactions> = POLLING
        .try_with(|calls| {
            let calls = calls.try_borrow();
            calls.map(|calls| calls.iter().map(|call| call.redactions.clone()).collect())
        })
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();
    let held: Vec<bool> = sent.iter().map(|sent| sent.changes(text)).collect();
    if !held.contains(&true) {
        return false;
    }
    // The guard's own panic says where the panic it raises again was raised.
    let Some(at) = info.location().filter(|at| at.file() != file!()) else {
        return true;
    };
    let Some(kept) = Withheld::new(text, at.to_string()) else {
        return true;
    };
    let keep = |calls: &RefCell<Vec<Polling>>| {
        let Ok(mut calls) = calls.try_borrow_mut() else {
            return;
        };
        for (call, _) in calls.iter_mut().zip(&held).filter(|(_, held)| **held) {
            call.withheld = Some(kept.clone());
        }
    };
    POLLING.try_with(keep).ok();
    true
}

/// The text of a panic's `payload`, where it has one.
fn said(payload: &(dyn Any + Send)) -> Option<&str> {
    let owned = payload.downcast_ref::<String>().map(String::as_str);
    owned.or_else(|| payload.downcast_ref::<&'static str>().copied())
}

/// A panic's `payload` as the text it is, or as it was where it is none.
fn owned(payload: Box<dyn Any + Send>) -> Result<String, Box<dyn Any + Send>> {
    match payload.downcast::<String>() {
        Ok(text) => Ok(*text),
        Err(payload) => Ok((*payload.downcast::<&'static str>()?).to_owned()),
    }
}

/// What `call` answers, as the host keeps a connector's answer: its error and its panic
/// scrubbed of what `redactions` holds.
///
/// Each call is made in the future it is given as, so that what a connector does before its own
/// future is made is caught too, and its error is received in it, since the connector's causes
/// are shown and dropped there.
async fn answered<V>(call: impl Future<Output = Result<V>>, redactions: &Redactions) -> Result<V> {
    let answered = async { call.await.map_err(|error| received(&error, redactions)) };
    unwound(answered, redactions).await
}

/// A source, a destination, a session or a table writer placed in process, with the secrets it
/// was sent; dropped, it drops the connector in a guarded scope.
pub(crate) struct Guarded<T> {
    /// Held until it is closed or dropped.
    inner: Option<T>,
    redactions: Redactions,
}

impl<T> Guarded<T> {
    /// `inner` guarded, with the secrets it was sent.
    pub(crate) fn new(inner: T, redactions: Redactions) -> Self {
        Self {
            inner: Some(inner),
            redactions,
        }
    }

    /// The connector, and the secrets it was sent.
    fn parts(&self) -> (&T, &Redactions) {
        let inner = self.inner.as_ref().expect(HELD);
        (inner, &self.redactions)
    }

    /// The connector, to call mutably, and the secrets it was sent.
    fn parts_mut(&mut self) -> (&mut T, &Redactions) {
        let inner = self.inner.as_mut().expect(HELD);
        (inner, &self.redactions)
    }
}

impl<T> Drop for Guarded<T> {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            asked(&self.redactions, || drop(inner));
        }
    }
}

impl Source for Guarded<Box<dyn Source>> {
    fn check(&self) -> BoxFuture<'_, Result<()>> {
        let (inner, redactions) = self.parts();
        Box::pin(answered(async move { inner.check().await }, redactions))
    }

    fn discover(&self) -> BoxFuture<'_, Result<Catalog>> {
        let (inner, redactions) = self.parts();
        Box::pin(async move {
            let catalog = answered(async move { inner.discover().await }, redactions).await?;
            named_catalog(catalog, redactions)
        })
    }

    fn plan<'a>(
        &'a self,
        stream: &'a StreamName,
        state: &'a StreamState,
    ) -> BoxFuture<'a, Result<PartitionPlan>> {
        let (inner, redactions) = self.parts();
        Box::pin(async move {
            let plan = answered(async move { inner.plan(stream, state).await }, redactions).await?;
            named_plan(plan, redactions)
        })
    }

    fn read(&self, request: ReadRequest, sink: PartitionSink) -> BoxFuture<'_, Result<()>> {
        let (inner, redactions) = self.parts();
        Box::pin(answered(
            async move { inner.read(request, sink).await },
            redactions,
        ))
    }

    fn committed<'a>(
        &'a self,
        stream: &'a StreamName,
        cursors: &'a [(PartitionId, Cursor)],
    ) -> BoxFuture<'a, Result<Vec<PartitionId>>> {
        let (inner, redactions) = self.parts();
        Box::pin(answered(
            async move { inner.committed(stream, cursors).await },
            redactions,
        ))
    }

    fn max_calls(&self) -> Option<NonZeroUsize> {
        let (inner, redactions) = self.parts();
        asked(redactions, || inner.max_calls())
    }
}

impl Destination for Guarded<Box<dyn Destination>> {
    fn capabilities(&self) -> &Capabilities {
        let (inner, redactions) = self.parts();
        asked(redactions, || inner.capabilities())
    }

    fn check(&self) -> BoxFuture<'_, Result<()>> {
        let (inner, redactions) = self.parts();
        Box::pin(answered(async move { inner.check().await }, redactions))
    }

    fn open<'a>(&'a self, context: &'a OpenContext) -> BoxFuture<'a, Result<OpenedSession>> {
        let (inner, redactions) = self.parts();
        Box::pin(async move {
            let opened = answered(async move { inner.open(context).await }, redactions).await?;
            Ok(OpenedSession {
                session: Box::new(Guarded::new(opened.session, redactions.clone())),
                ..opened
            })
        })
    }

    fn max_calls(&self) -> Option<NonZeroUsize> {
        let (inner, redactions) = self.parts();
        asked(redactions, || inner.max_calls())
    }
}

impl DestinationSession for Guarded<Box<dyn DestinationSession>> {
    fn apply_schema<'a>(&'a mut self, change: &'a TableChange) -> BoxFuture<'a, Result<()>> {
        let (inner, redactions) = self.parts_mut();
        Box::pin(answered(
            async move { inner.apply_schema(change).await },
            redactions,
        ))
    }

    fn writer<'a>(
        &'a mut self,
        table: &'a TableRef,
    ) -> BoxFuture<'a, Result<Box<dyn DestinationWriter>>> {
        let (inner, redactions) = self.parts_mut();
        Box::pin(async move {
            let writer = answered(async move { inner.writer(table).await }, redactions).await?;
            let writer = Guarded::new(writer, redactions.clone());
            Ok(Box::new(writer) as Box<dyn DestinationWriter>)
        })
    }

    fn commit<'a>(&'a mut self, meta: &'a CommitMeta) -> BoxFuture<'a, Result<Receipt>> {
        let (inner, redactions) = self.parts_mut();
        Box::pin(answered(
            async move { inner.commit(meta).await },
            redactions,
        ))
    }

    fn close(mut self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        let redactions = self.redactions.clone();
        // Taken as the close is first polled: a close dropped before drops the session guarded.
        Box::pin(async move {
            let closing = async move { self.inner.take().expect(HELD).close().await };
            answered(closing, &redactions).await
        })
    }
}

impl DestinationWriter for Guarded<Box<dyn DestinationWriter>> {
    fn write(&mut self, segment: SegmentId, batch: RecordBatch) -> BoxFuture<'_, Result<()>> {
        let (inner, redactions) = self.parts_mut();
        Box::pin(answered(
            async move { inner.write(segment, batch).await },
            redactions,
        ))
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<WriteStats>> {
        let (inner, redactions) = self.parts_mut();
        Box::pin(answered(async move { inner.flush().await }, redactions))
    }
}
