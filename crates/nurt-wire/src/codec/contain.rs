//! Contains a panic of Arrow's readers: the decoder refuses the frame with a typed error, and
//! the panic is not printed; and wraps the process's panic hook once, for the decoder and for
//! what else holds a panic back from it.

#[cfg(test)]
mod tests;

use std::any::Any;
use std::cell::Cell;
use std::panic::{self, AssertUnwindSafe, PanicHookInfo, catch_unwind};
use std::sync::{Once, OnceLock};
use std::thread;

use crate::error::{Frame, WireError};
use crate::limits::PANIC_TEXT_BYTES;

thread_local! {
    /// Whether this thread is decoding inside [`contained`].
    static CONTAINING: Cell<bool> = const { Cell::new(false) };
}

/// Installs the hook that keeps a contained panic, and one [`WITHHELD`] holds back, quiet.
static QUIET: Once = Once::new();

/// What, besides the decoder, holds a panic back from the process's panic hook: the first
/// function [`quiet_panics`] was given.
static WITHHELD: OnceLock<fn(&PanicHookInfo<'_>) -> bool> = OnceLock::new();

/// Wraps the process's panic hook, once for the process, in one that skips it for a panic the
/// decoder contains and for one `withheld` holds back; any other reaches it as it was raised.
///
/// It is nurt-host's, and nurt-host gives a single `withheld`: only the first given is kept, and
/// asked of each panic from then on, so another caller's is never asked. The decoder's first use
/// wraps the hook too, so whichever comes first does. Called on a thread that panics, which
/// cannot change the hook, it wraps nothing, and a later call does. A hook installed after the
/// first wrap sees each panic as it was raised.
pub fn quiet_panics(withheld: fn(&PanicHookInfo<'_>) -> bool) {
    WITHHELD.get_or_init(|| withheld);
    quiet();
}

/// Wraps the process's panic hook, unless it was wrapped or this thread panics.
fn quiet() {
    if !thread::panicking() {
        QUIET.call_once(quieted);
    }
}

/// Runs `decode`, turning an Arrow error or a panic into a [`WireError`].
///
/// The first call wraps the process's panic hook, as [`quiet_panics`] does: a panic this
/// function contains skips the hook.
pub(super) fn contained<T>(
    frame: Frame,
    decode: impl FnOnce() -> Result<T, arrow_schema::ArrowError>,
) -> Result<T, WireError> {
    quiet();
    CONTAINING.set(true);
    let decoded = catch_unwind(AssertUnwindSafe(decode));
    CONTAINING.set(false);
    match decoded {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(source)) => Err(WireError::Arrow {
            frame,
            encoding: false,
            source,
        }),
        Err(payload) => Err(WireError::Panicked {
            frame,
            message: text(payload.as_ref()),
        }),
    }
}

/// Wraps the process's panic hook in one that skips it for a panic of a thread decoding inside
/// [`contained`], and for one [`WITHHELD`] holds back.
fn quieted() {
    let previous = panic::take_hook();
    panic::set_hook(Box::new(move |info| {
        let quiet = CONTAINING.get() || WITHHELD.get().is_some_and(|withheld| withheld(info));
        if !quiet {
            previous(info);
        }
    }));
}

/// The text of a panic's `payload`, cut to [`PANIC_TEXT_BYTES`]: its printable ASCII as it is, any
/// other character escaped.
fn text(payload: &(dyn Any + Send)) -> String {
    let raw = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or_default();
    let limit = usize::try_from(PANIC_TEXT_BYTES).unwrap_or(usize::MAX);
    let mut text = String::new();
    for char in raw.chars() {
        let before = text.len();
        if char.is_ascii_graphic() || char == ' ' {
            text.push(char);
        } else {
            text.extend(char.escape_default());
        }
        if text.len() > limit {
            text.truncate(before);
            break;
        }
    }
    text
}
