//! The tables state records as a stream's own: its table's and its child tables', in its
//! namespace under its name.

#[cfg(test)]
mod tests;

use nurt_connector::{PipelineState, StreamName, TablePath};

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
