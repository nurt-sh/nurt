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

/// A guarded call being polled: the secrets it was sent, and what the process's panic hook was
/// shown of a panic it raised.
struct Polling {
    redactions: Redactions,
    hooked: Hooked,
}

/// A guarded call's panic: what it unwound with, and what the process's panic hook was shown
/// of it.
struct Panicked {
    payload: Box<dyn Any + Send>,
    hooked: Hooked,
}

/// What the process's panic hook was shown of a guarded call's panic.
#[derive(Clone, Copy)]
enum Hooked {
    /// The panic as it was raised: it held no text, or none a call being polled was sent.
    AsRaised,
    /// Nothing: its text held one, so it is raised again once scrubbed.
    Withheld,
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
/// call this thread is polling skips the hook, and is raised again here, scrubbed, for the hook
/// to show; any other reaches the hook installed before as it was raised.
pub(crate) async fn unwound<F: Future>(call: F, redactions: &Redactions) -> F::Output {
    let mut call = pin!(call);
    poll_fn(|context| {
        let answered = polled(redactions, || call.as_mut().poll(context));
        let Panicked { payload, hooked } = match answered {
            Ok(poll) => return poll,
            Err(panicked) => panicked,
        };
        match (scrubbed(payload, redactions), hooked) {
            (Ok(message), Hooked::Withheld) => panic::panic_any(message),
            (Ok(message), Hooked::AsRaised) => panic::resume_unwind(Box::new(message)),
            (Err(payload), _) => panic::resume_unwind(payload),
        }
    })
    .await
}

/// What `poll` answers, run as a poll of a guarded call sent `redactions`, or its panic.
fn polled<T>(redactions: &Redactions, poll: impl FnOnce() -> T) -> Result<T, Panicked> {
    WRAPPED.call_once(wrap);
    let polling = Polling {
        redactions: redactions.clone(),
        hooked: Hooked::AsRaised,
    };
    POLLING.with_borrow_mut(|calls| calls.push(polling));
    let polled = panic::catch_unwind(AssertUnwindSafe(poll));
    let polling = POLLING.with_borrow_mut(Vec::pop);
    let hooked = polling.map_or(Hooked::AsRaised, |call| call.hooked);
    polled.map_err(|payload| Panicked { payload, hooked })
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

/// Whether `info` is a panic whose text scrubbing changes, of a thread polling a guarded call:
/// the innermost call is told what the hook was shown of it, the last panic it raised deciding.
fn withheld(info: &PanicHookInfo<'_>) -> bool {
    let withheld = holds_a_secret(info);
    let hooked = if withheld {
        Hooked::Withheld
    } else {
        Hooked::AsRaised
    };
    POLLING
        .try_with(|calls| {
            if let Ok(mut calls) = calls.try_borrow_mut()
                && let Some(innermost) = calls.last_mut()
            {
                innermost.hooked = hooked;
            }
        })
        .ok();
    withheld
}

/// Whether scrubbing `info`'s text with the secrets of any guarded call this thread is polling
/// changes it.
fn holds_a_secret(info: &PanicHookInfo<'_>) -> bool {
    let Some(message) = info.payload_as_str() else {
        return false;
    };
    // Copied out, so that no borrow is held while scrubbing.
    let sent: Vec<Redactions> = POLLING
        .try_with(|calls| {
            let calls = calls.try_borrow().map(|calls| {
                let sent = calls.iter().map(|call| call.redactions.clone());
                sent.collect()
            });
            calls.unwrap_or_default()
        })
        .unwrap_or_default();
    let holds = |redactions: &Redactions| redactions.scrubbed(message.to_owned()) != message;
    sent.iter().any(holds)
}

/// A panic's `payload` scrubbed: its message, where it is text; any other payload as it is,
/// since it says nothing.
fn scrubbed(
    payload: Box<dyn Any + Send>,
    redactions: &Redactions,
) -> Result<String, Box<dyn Any + Send>> {
    let message = match payload.downcast::<String>() {
        Ok(message) => *message,
        Err(payload) => (*payload.downcast::<&'static str>()?).to_owned(),
    };
    Ok(redactions.scrubbed(message))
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
