//! What a reset names a stream by, and the stream of those the pipeline's state records that it
//! names.

use std::collections::BTreeSet;
use std::fmt;

use nurt_connector::{PipelineState, StreamName};

use crate::error::{Code, Error, codes};

/// A stream a reset names: as it shows, or by its identity.
///
/// A reset finds the stream among those the pipeline's state records, never in the source's
/// catalog, so a stream the source no longer serves, or a source that cannot be reached, takes no
/// part in it.
///
/// ```
/// use nurt_connector::StreamName;
/// use nurt_engine::StreamSelector;
///
/// let shown = StreamSelector::from("public.orders");
/// let identity = StreamName::with_namespace("public", "orders").expect("a stream's name");
/// assert_ne!(shown, StreamSelector::from(identity));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamSelector {
    /// As the stream shows, in state as in a catalog: its namespace, a dot and its name, or its
    /// name alone.
    Shown(String),
    /// By its namespace and name: for one of two recorded streams that show alike, since a dot in
    /// a shown name does not say where a namespace ends.
    Identity(StreamName),
}

impl From<&str> for StreamSelector {
    fn from(shown: &str) -> Self {
        Self::Shown(shown.to_owned())
    }
}

impl From<&String> for StreamSelector {
    fn from(shown: &String) -> Self {
        Self::Shown(shown.clone())
    }
}

impl From<String> for StreamSelector {
    fn from(shown: String) -> Self {
        Self::Shown(shown)
    }
}

impl From<StreamName> for StreamSelector {
    fn from(identity: StreamName) -> Self {
        Self::Identity(identity)
    }
}

impl fmt::Display for StreamSelector {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Shown(shown) => formatter.write_str(shown),
            Self::Identity(identity) => identity.fmt(formatter),
        }
    }
}

impl StreamSelector {
    /// The stream this names of those `state` records: by where its reads stand, or by a reset's
    /// marker, never by its tables or a mark of its source alone.
    ///
    /// # Errors
    ///
    /// `stream_not_found` where state records no stream this names, and `stream_ambiguous` where
    /// it records more than one that a shown name shows as, each named in the refusal by its
    /// identity. A shown name is named in the refusal as given.
    pub(crate) fn recorded(&self, state: &PipelineState) -> Result<StreamName, Error> {
        let recorded: BTreeSet<&StreamName> = state.streams.keys().chain(&state.resets).collect();
        let names = |stream: &&StreamName| match self {
            Self::Identity(identity) => *stream == identity,
            Self::Shown(shown) => shows_as(stream, shown),
        };
        let found: Vec<&StreamName> = recorded.into_iter().filter(names).collect();
        match found.as_slice() {
            [stream] => Ok((*stream).clone()),
            [] => Err(self.refused(
                codes::STREAM_NOT_FOUND,
                "the pipeline recorded nothing of it",
            )),
            [..] => {
                let detail = format!(
                    "{} streams the pipeline recorded show as it, {}: name the one meant by its \
                     identity, its namespace and its name apart",
                    found.len(),
                    identities(&found)
                );
                Err(self.refused(codes::STREAM_AMBIGUOUS, &detail))
            }
        }
    }

    /// The refusal of this stream as `code`, saying `detail`, naming the stream as the reset did.
    fn refused(&self, code: Code, detail: &str) -> Error {
        let refused = Error::config(format!("stream {self}: {detail}")).with_code(code);
        let named = match self {
            Self::Identity(identity) => Some(identity.clone()),
            Self::Shown(shown) => StreamName::new(shown).ok(),
        };
        match named {
            Some(named) => refused.with_stream(&named),
            None => refused,
        }
    }
}

/// `streams` by their identities, each its name and its namespace apart: `` `c` in namespace
/// `a.b` and `b.c` in namespace `a` ``.
fn identities(streams: &[&StreamName]) -> String {
    let identity = |stream: &&StreamName| match stream.namespace() {
        Some(namespace) => format!("`{}` in namespace `{namespace}`", stream.name()),
        None => format!("`{}` in no namespace", stream.name()),
    };
    let named: Vec<String> = streams.iter().map(identity).collect();
    match named.split_last() {
        Some((last, [])) => last.clone(),
        Some((last, before)) => format!("{} and {last}", before.join(", ")),
        None => String::new(),
    }
}

/// Whether `stream` shows as `shown`: its namespace, a dot and its name, or its name alone.
fn shows_as(stream: &StreamName, shown: &str) -> bool {
    match stream.namespace() {
        Some(namespace) => shown
            .strip_prefix(namespace)
            .and_then(|rest| rest.strip_prefix('.'))
            .is_some_and(|rest| rest == stream.name()),
        None => shown == stream.name(),
    }
}
