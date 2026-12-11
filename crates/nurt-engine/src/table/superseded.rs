//! Tables recorded under a namespaced stream's shown name, one segment, as `["shop.items"]` for
//! the stream `items` of the namespace `shop`, where no path of its own reaches them.
//!
//! A table under a shown name is the stream's of no namespace of that name where state records
//! one, and otherwise the namespaced streams' shown as it. No load strands a namespaced stream's
//! tables under its shown name, resumes beside tables its reads stand on, or takes over another
//! stream's: each is refused until a reset with tables drops them.

#[cfg(test)]
mod tests;

use nurt_connector::{PipelineState, StreamName, StreamState, TablePath};

use crate::error::{Error, codes, parts};

/// Refuses a load of `stream` that would strand tables under its shown name, resume beside tables
/// its reads stand on, or take over tables state records for another stream under its shown name.
///
/// # Errors
///
/// `table_path_superseded`, a Config error:
/// - for a namespaced stream whose tables state records under its shown name (see [`tables`]);
/// - for a namespaced stream whose reads state records, with no table of its own and tables under
///   its shown name, which a stream of no namespace of that name holds;
/// - for a stream of no namespace, recorded nowhere, at whose table's path state records tables a
///   namespaced stream shown as it, with no table of its own, may hold.
pub(crate) fn check(state: &PipelineState, stream: &StreamName) -> Result<(), Error> {
    let shown = stream.to_string();
    if stream.namespace().is_some() {
        let stands = reads(state, stream)
            && own(state, stream).next().is_none()
            && under(state, &shown).next().is_some();
        if stands || !tables(state, stream).is_empty() {
            return Err(Error::config(format!(
                "stream {stream}: state records tables under its shown name, one segment, rather \
                 than its namespace and name, which a load would leave behind or resume beside; \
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
            "stream {stream}: state records tables at its table's path that may be those of the \
             stream {}, shown as it, which has no table of its own; reset that stream with its \
             tables first, which drops them",
            parts(owner)
        ))
        .with_code(codes::TABLE_PATH_SUPERSEDED)
        .with_stream(stream)),
        None => Ok(()),
    }
}

/// The paths of the tables state records under the namespaced `stream`'s shown name, outside any
/// namespace, which a reset of it with its tables drops: none where it has no namespace or is
/// recorded nowhere, or where state records a stream of no namespace of its shown name, whose
/// tables they are.
pub(crate) fn tables(state: &PipelineState, stream: &StreamName) -> Vec<TablePath> {
    if stream.namespace().is_none() || !recorded(state, stream) {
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
             tables at once, by their identities through the Rust or Python API, since the \
             command line names a stream as it is shown",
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

/// The paths of `stream`'s own tables state records, its table's and its child tables': in its
/// namespace, under its name.
///
/// Paths sort by namespace, then segments, so these follow its table's path one after another,
/// and a range finds them without reading any other.
pub(crate) fn own<'a>(
    state: &'a PipelineState,
    stream: &'a StreamName,
) -> impl Iterator<Item = &'a TablePath> {
    state
        .tables
        .range(TablePath::of(stream)..)
        .map(|(path, _)| path)
        .take_while(move |path| {
            path.namespace() == stream.namespace() && path.segments().next() == Some(stream.name())
        })
}

/// The paths state records outside any namespace whose first segment is `shown`, which a range
/// finds as [`own`] finds a stream's.
fn under<'a>(state: &'a PipelineState, shown: &'a str) -> impl Iterator<Item = &'a TablePath> {
    let first = TablePath::new([shown]).ok();
    first.into_iter().flat_map(move |first| {
        state
            .tables
            .range(first..)
            .map(|(path, _)| path)
            .take_while(move |path| {
                path.namespace().is_none() && path.segments().next() == Some(shown)
            })
    })
}

/// The namespaced streams state records, shown as `shown`, with no table of their own.
fn claimants<'a>(state: &'a PipelineState, shown: &'a str) -> impl Iterator<Item = &'a StreamName> {
    state
        .streams
        .keys()
        .chain(&state.resets)
        .filter(move |stream| {
            stream.namespace().is_some()
                && shows_as(stream, shown)
                && own(state, stream).next().is_none()
        })
}

/// Whether `stream` is shown as `shown`: its namespace, a dot and its name, or its name alone.
fn shows_as(stream: &StreamName, shown: &str) -> bool {
    match stream.namespace() {
        Some(namespace) => shown
            .strip_prefix(namespace)
            .and_then(|rest| rest.strip_prefix('.'))
            .is_some_and(|name| name == stream.name()),
        None => shown == stream.name(),
    }
}
