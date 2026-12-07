//! A connector placed in process, whose errors and panics reach the engine, and its panics the
//! process's panic hook, as a host keeps a connector's: scrubbed of the secrets it was sent,
//! shown, and bounded, causes included; and whose catalog and plans name nothing by one.

use std::any::Any;
use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::num::NonZeroUsize;
use std::panic::{self, AssertUnwindSafe, PanicHookInfo};
use std::pin::pin;
use std::sync::Once;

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
    /// The guarded calls this thread is polling, the innermost last.
    static POLLING: RefCell<Vec<Polling>> = const { RefCell::new(Vec::new()) };
}

/// Wraps the process's panic hook on a guarded call's first poll.
static WRAPPED: Once = Once::new();

/// A guarded call being polled: the secrets it was sent, and the last of its panics the process's
/// panic hook withheld.
struct Polling {
    redactions: Redactions,
    withheld: Option<Withheld>,
}

/// A panic the process's panic hook withheld: where its text lies, which the panic carries
/// unmoved to the guard that catches it, and where it was raised.
struct Withheld {
    address: usize,
    length: usize,
    at: String,
}

impl Withheld {
    /// Whether `text` is this panic's, not a copy of it.
    fn of(&self, text: &str) -> bool {
        text.as_ptr().addr() == self.address && text.len() == self.length
    }
}

/// `error` as the host keeps it: nothing `redactions` holds is in its message or any of its
/// causes, which are text from here on, and its code is kept whole or withheld as
/// `invalid_code`.
pub(crate) fn received(error: &ConnectorError, redactions: &Redactions) -> ConnectorError {
    error.received(&|text| redactions.scrubbed(text))
}

/// What `call` answers; should it panic, the panic unwinds on with nothing `redactions` holds
/// in its message, which whatever catches it may show.
///
/// The first poll wraps the process's panic hook. A panic whose text holds a secret of a guarded
/// call this thread is polling skips the hook, and is raised again here, scrubbed and saying
/// where it was raised, for the hook to show; any other reaches the hook installed before as it
/// was raised.
pub(crate) async fn unwound<F: Future>(call: F, redactions: &Redactions) -> F::Output {
    let mut call = pin!(call);
    // A panic the connector caught may be raised again in a later poll.
    let mut withheld = None;
    poll_fn(|context| polled(redactions, &mut withheld, || call.as_mut().poll(context))).await
}

/// What `poll` answers, run as a poll of a guarded call sent `redactions`, the last of whose
/// panics the hook withheld is `withheld`; should it panic, the panic is [`raised`] again.
fn polled<T>(
    redactions: &Redactions,
    withheld: &mut Option<Withheld>,
    poll: impl FnOnce() -> T,
) -> T {
    WRAPPED.call_once(wrap);
    let polling = Polling {
        redactions: redactions.clone(),
        withheld: withheld.take(),
    };
    POLLING.with_borrow_mut(|calls| calls.push(polling));
    let polled = panic::catch_unwind(AssertUnwindSafe(poll));
    *withheld = POLLING
        .with_borrow_mut(Vec::pop)
        .and_then(|call| call.withheld);
    polled.unwrap_or_else(|payload| raised(payload, redactions, withheld.as_ref()))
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
        Some(at) => panic::panic_any(format!("{text} (panicked at {at})")),
        None => panic::panic_any(text),
    }
}

/// Wraps the process's panic hook in one that skips it for a panic [`withheld`] holds back.
fn wrap() {
    let previous = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        if !withheld(info) {
            previous(info);
        }
    }));
}

/// Whether `info` is a panic whose text scrubbing with the secrets of any guarded call this
/// thread is polling changes: each such call keeps where it was raised.
fn withheld(info: &PanicHookInfo<'_>) -> bool {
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
    let keep = |calls: &RefCell<Vec<Polling>>| {
        let Ok(mut calls) = calls.try_borrow_mut() else {
            return;
        };
        for (call, _) in calls.iter_mut().zip(&held).filter(|(_, held)| **held) {
            call.withheld = Some(Withheld {
                address: text.as_ptr().addr(),
                length: text.len(),
                at: at.to_string(),
            });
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
/// future is made is caught too.
async fn answered<V>(call: impl Future<Output = Result<V>>, redactions: &Redactions) -> Result<V> {
    let answer = unwound(call, redactions).await;
    answer.map_err(|error| received(&error, redactions))
}

/// A source, a destination, a session or a table writer placed in process, with the secrets it
/// was sent.
pub(crate) struct Guarded<T> {
    pub(crate) inner: T,
    pub(crate) redactions: Redactions,
}

impl Source for Guarded<Box<dyn Source>> {
    fn check(&self) -> BoxFuture<'_, Result<()>> {
        let Self { inner, redactions } = self;
        Box::pin(answered(async move { inner.check().await }, redactions))
    }

    fn discover(&self) -> BoxFuture<'_, Result<Catalog>> {
        let Self { inner, redactions } = self;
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
        let Self { inner, redactions } = self;
        Box::pin(async move {
            let plan = answered(async move { inner.plan(stream, state).await }, redactions).await?;
            named_plan(plan, redactions)
        })
    }

    fn read(&self, request: ReadRequest, sink: PartitionSink) -> BoxFuture<'_, Result<()>> {
        let Self { inner, redactions } = self;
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
        let Self { inner, redactions } = self;
        Box::pin(answered(
            async move { inner.committed(stream, cursors).await },
            redactions,
        ))
    }

    fn max_calls(&self) -> Option<NonZeroUsize> {
        self.inner.max_calls()
    }
}

impl Destination for Guarded<Box<dyn Destination>> {
    fn capabilities(&self) -> &Capabilities {
        self.inner.capabilities()
    }

    fn check(&self) -> BoxFuture<'_, Result<()>> {
        let Self { inner, redactions } = self;
        Box::pin(answered(async move { inner.check().await }, redactions))
    }

    fn open<'a>(&'a self, context: &'a OpenContext) -> BoxFuture<'a, Result<OpenedSession>> {
        let Self { inner, redactions } = self;
        Box::pin(async move {
            let opened = answered(async move { inner.open(context).await }, redactions).await?;
            Ok(OpenedSession {
                session: Box::new(Guarded {
                    inner: opened.session,
                    redactions: redactions.clone(),
                }),
                ..opened
            })
        })
    }

    fn max_calls(&self) -> Option<NonZeroUsize> {
        self.inner.max_calls()
    }
}

impl DestinationSession for Guarded<Box<dyn DestinationSession>> {
    fn apply_schema<'a>(&'a mut self, change: &'a TableChange) -> BoxFuture<'a, Result<()>> {
        let Self { inner, redactions } = self;
        Box::pin(answered(
            async move { inner.apply_schema(change).await },
            redactions,
        ))
    }

    fn writer<'a>(
        &'a mut self,
        table: &'a TableRef,
    ) -> BoxFuture<'a, Result<Box<dyn DestinationWriter>>> {
        let Self { inner, redactions } = self;
        Box::pin(async move {
            let writer = answered(async move { inner.writer(table).await }, redactions).await?;
            let redactions = redactions.clone();
            Ok(Box::new(Guarded {
                inner: writer,
                redactions,
            }) as Box<dyn DestinationWriter>)
        })
    }

    fn commit<'a>(&'a mut self, meta: &'a CommitMeta) -> BoxFuture<'a, Result<Receipt>> {
        let Self { inner, redactions } = self;
        Box::pin(answered(
            async move { inner.commit(meta).await },
            redactions,
        ))
    }

    fn close(self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        let Self { inner, redactions } = *self;
        Box::pin(async move { answered(async move { inner.close().await }, &redactions).await })
    }
}

impl DestinationWriter for Guarded<Box<dyn DestinationWriter>> {
    fn write(&mut self, segment: SegmentId, batch: RecordBatch) -> BoxFuture<'_, Result<()>> {
        let Self { inner, redactions } = self;
        Box::pin(answered(
            async move { inner.write(segment, batch).await },
            redactions,
        ))
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<WriteStats>> {
        let Self { inner, redactions } = self;
        Box::pin(answered(async move { inner.flush().await }, redactions))
    }
}
