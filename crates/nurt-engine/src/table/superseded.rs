//! The tables a build that gave a namespace no level of its own recorded for a namespaced stream:
//! under its shown name, one segment, as `["shop.items"]` for the stream `items` of the namespace
//! `shop`, where no path of its own reaches them.
//!
//! A table under a shown name is the stream's of no namespace of that name where state records
//! one, and otherwise the namespaced streams' shown as it. No load begins a namespaced stream's
//! table again beside the tables its reads stand on, nor takes over another stream's: each is
//! refused until a reset with tables drops them.

#[cfg(test)]
mod tests;

use nurt_connector::{PipelineState, StreamName, StreamState, TablePath};

use crate::error::{Error, codes, parts};

/// Refuses a load of `stream` that would begin its table again beside the tables its reads stand
/// on, or take over the tables state records for another stream under its shown name.
///
/// # Errors
///
/// `table_path_superseded`, a Config error: for a namespaced stream whose reads state records,
/// with no table of its own and tables under its shown name; and for a stream of no namespace,
/// recorded nowhere, at whose table's path state records tables of a namespaced stream shown as
/// it.
pub(crate) fn check(state: &PipelineState, stream: &StreamName) -> Result<(), Error> {
    let shown = stream.to_string();
    if stream.namespace().is_some() {
        if reads(state, stream) && !own(state, stream) && under(state, &shown).next().is_some() {
            return Err(Error::config(format!(
                "stream {stream}: state records its tables under its shown name, as a build that \
                 gave a namespace no level of its own named them, and its reads stand on them; \
                 reset the stream with its tables, and it loads from its beginning into a table \
                 of its own"
            ))
            .with_code(codes::TABLE_PATH_SUPERSEDED)
            .with_stream(stream));
        }
        return Ok(());
    }
    if recorded(state, stream) || under(state, &shown).next().is_none() {
        return Ok(());
    }
    match claimants(state, &shown).next() {
        Some(owner) => Err(Error::config(format!(
            "stream {stream}: state records tables at its table's path that a build that gave a \
             namespace no level of its own recorded for the stream {}; reset that stream with its \
             tables first",
            parts(owner)
        ))
        .with_code(codes::TABLE_PATH_SUPERSEDED)
        .with_stream(stream)),
        None => Ok(()),
    }
}

/// The paths of the tables state records for the namespaced `stream` under its shown name: none
/// where it has no namespace, is recorded nowhere or has a table of its own, or where state
/// records a stream of no namespace of its shown name, whose tables they are.
pub(crate) fn tables(state: &PipelineState, stream: &StreamName) -> Vec<TablePath> {
    if stream.namespace().is_none() || !recorded(state, stream) || own(state, stream) {
        return Vec::new();
    }
    let shown = stream.to_string();
    if StreamName::new(&shown).is_ok_and(|plain| recorded(state, &plain)) {
        return Vec::new();
    }
    under(state, &shown).cloned().collect()
}

/// Refuses a reset of `stream`'s tables, among the streams `resetting`, that would drop tables
/// under its shown name a namespaced stream shown as it, with no table of its own, may hold, and
/// whose reads, left by the reset, stand on them: its next load would resume into a new table.
///
/// # Errors
///
/// `stream_ambiguous`, a Config error.
pub(crate) fn sole(
    state: &PipelineState,
    stream: &StreamName,
    resetting: &[StreamName],
) -> Result<(), Error> {
    let shown = stream.to_string();
    let drops = match stream.namespace() {
        Some(_) => !tables(state, stream).is_empty(),
        None => under(state, &shown).next().is_some(),
    };
    if !drops {
        return Ok(());
    }
    let left = claimants(state, &shown)
        .find(|other| *other != stream && reads(state, other) && !resetting.contains(other));
    match left {
        Some(other) => Err(Error::config(format!(
            "stream {stream}: state records tables under its shown name that the stream {}, \
             shown as it, may hold too, and whose reads stand on them; reset both with their \
             tables at once",
            parts(other)
        ))
        .with_code(codes::STREAM_AMBIGUOUS)
        .with_stream(stream)),
        None => Ok(()),
    }
}

/// Whether state records reads of `stream` a load would resume from.
fn reads(state: &PipelineState, stream: &StreamName) -> bool {
    state
        .streams
        .get(stream)
        .is_some_and(|read| *read != StreamState::default())
}

/// Whether state records `stream`: its reads, or a reset of it.
fn recorded(state: &PipelineState, stream: &StreamName) -> bool {
    state.streams.contains_key(stream) || state.resets.contains(stream)
}

/// Whether state records a table of `stream`'s own: in its namespace, under its name.
fn own(state: &PipelineState, stream: &StreamName) -> bool {
    state
        .tables
        .keys()
        .any(|path| path.stream().as_ref() == Some(stream))
}

/// The paths state records outside any namespace whose first segment is `shown`.
fn under<'a>(state: &'a PipelineState, shown: &'a str) -> impl Iterator<Item = &'a TablePath> {
    state
        .tables
        .keys()
        .filter(move |path| path.namespace().is_none() && path.segments().next() == Some(shown))
}

/// The namespaced streams state records, shown as `shown`, with no table of their own.
fn claimants<'a>(state: &'a PipelineState, shown: &'a str) -> impl Iterator<Item = &'a StreamName> {
    state
        .streams
        .keys()
        .chain(&state.resets)
        .filter(move |stream| {
            stream.namespace().is_some() && stream.to_string() == shown && !own(state, stream)
        })
}
