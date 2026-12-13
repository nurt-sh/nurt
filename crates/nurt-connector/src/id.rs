//! Validated identifiers shared by connectors and the engine.

#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;

use serde::de::value::{MapAccessDeserializer, SeqAccessDeserializer};
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::LimitExceeded;
use crate::limits::{
    MAX_CONNECTOR_ID_BYTES, MAX_PARTITION_ID_BYTES, MAX_PIPELINE_ID_BYTES, MAX_STREAM_NAME_BYTES,
    MAX_TABLE_PATH_SEGMENT_BYTES,
};

/// Why a value was rejected as an identifier.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    /// The value is empty.
    #[error("{kind} is empty")]
    Empty {
        /// The identifier being built.
        kind: &'static str,
    },
    /// The value is longer than the identifier allows.
    #[error("{kind} is {} bytes; the limit is {}", .limit.actual, .limit.limit)]
    TooLong {
        /// The identifier being built.
        kind: &'static str,
        /// The limit of its bytes it passed, named for its kind, as `partition id bytes`.
        limit: LimitExceeded,
    },
    /// The value contains a character the identifier does not allow, which its message quotes
    /// as [`in_quotes`](crate::in_quotes) quotes a name.
    #[error("{kind} contains {}, which is not allowed", crate::text::quoted(.character))]
    InvalidChar {
        /// The identifier being built.
        kind: &'static str,
        /// The first offending character.
        character: char,
    },
}

impl IdError {
    /// The limit a value too long passed, which a refusal for its length alone carries.
    pub fn limit(&self) -> Option<LimitExceeded> {
        match self {
            Self::TooLong { limit, .. } => Some(*limit),
            Self::Empty { .. } | Self::InvalidChar { .. } => None,
        }
    }
}

/// A kind of identifier: its name, as its refusal names it, and the limit of its bytes, by the
/// name its refusal for length gives it.
#[derive(Clone, Copy)]
pub(crate) struct Kind {
    pub(crate) name: &'static str,
    pub(crate) limit: &'static str,
    pub(crate) max: usize,
}

/// A [`PipelineId`].
const PIPELINE_ID: Kind = Kind {
    name: "pipeline id",
    limit: "pipeline id bytes",
    max: MAX_PIPELINE_ID_BYTES,
};

/// A [`ConnectorId`].
const CONNECTOR_ID: Kind = Kind {
    name: "connector id",
    limit: "connector id bytes",
    max: MAX_CONNECTOR_ID_BYTES,
};

/// A [`PartitionId`], whose limit the protocol names, so a served source's refusal carries it.
const PARTITION_ID: Kind = Kind {
    name: "partition id",
    limit: nurt_wire::Limit::PartitionIdBytes.name(),
    max: MAX_PARTITION_ID_BYTES,
};

/// A [`StreamName`]'s name.
const STREAM_NAME: Kind = Kind {
    name: "stream name",
    limit: "stream name bytes",
    max: MAX_STREAM_NAME_BYTES,
};

/// A [`StreamName`]'s namespace.
const STREAM_NAMESPACE: Kind = Kind {
    name: "stream namespace",
    limit: "stream namespace bytes",
    max: MAX_STREAM_NAME_BYTES,
};

/// A segment of a [`TablePath`].
const TABLE_PATH_SEGMENT: Kind = Kind {
    name: "table path segment",
    limit: "table path segment bytes",
    max: MAX_TABLE_PATH_SEGMENT_BYTES,
};

/// Checks `value` as an identifier of `kind`, within its limit, every character of it `allowed`.
pub(crate) fn validate(
    kind: Kind,
    value: &str,
    allowed: impl Fn(char) -> bool,
) -> Result<(), IdError> {
    if value.is_empty() {
        return Err(IdError::Empty { kind: kind.name });
    }
    if value.len() > kind.max {
        return Err(IdError::TooLong {
            kind: kind.name,
            limit: LimitExceeded::new(kind.limit, kind.max, value.len()),
        });
    }
    match value.chars().find(|c| !allowed(*c)) {
        Some(character) => Err(IdError::InvalidChar {
            kind: kind.name,
            character,
        }),
        None => Ok(()),
    }
}

/// Whether `c` may be part of a name a reader is shown: one that neither acts on a terminal nor
/// hides or reorders what is around it.
pub(crate) fn printable(c: char) -> bool {
    !crate::text::deceives(c)
}

macro_rules! text_id {
    ($(#[$doc:meta])* $name:ident, $kind:expr, $allowed:expr) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize)]
        #[serde(try_from = "String")]
        pub struct $name(Arc<str>);

        impl $name {
            /// Validates `value` as this identifier.
            pub fn parse(value: impl AsRef<str>) -> Result<Self, IdError> {
                let value = value.as_ref();
                validate($kind, value, $allowed)?;
                Ok(Self(Arc::from(value)))
            }

            /// The identifier's text.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                Self::parse(value)
            }
        }

        impl Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.0)
            }
        }
    };
}

text_id!(
    /// A pipeline's name, which all state is keyed on: 1 to
    /// [`MAX_PIPELINE_ID_BYTES`] bytes of `[A-Za-z0-9._-]`.
    PipelineId,
    PIPELINE_ID,
    |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')
);

text_id!(
    /// A connector's identifier, such as `sh.nurt.postgres`: 1 to
    /// [`MAX_CONNECTOR_ID_BYTES`] bytes of `[a-z0-9._-]`.
    ConnectorId,
    CONNECTOR_ID,
    |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-')
);

text_id!(
    /// A source-defined slice of a stream: 1 to [`MAX_PARTITION_ID_BYTES`] bytes without
    /// control characters.
    PartitionId,
    PARTITION_ID,
    printable
);

impl PartitionId {
    /// `whole`: the id of the only partition of a stream that is not split.
    pub fn whole() -> Self {
        Self(Arc::from("whole"))
    }
}

/// A source-side stream name, with an optional namespace such as a database schema.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "RawStreamName")]
pub struct StreamName {
    namespace: Option<Arc<str>>,
    name: Arc<str>,
}

/// A [`StreamName`] as serialized, validated before it becomes one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStreamName {
    #[serde(deserialize_with = "Option::deserialize")]
    namespace: Option<String>,
    name: String,
}

impl TryFrom<RawStreamName> for StreamName {
    type Error = IdError;

    fn try_from(raw: RawStreamName) -> Result<Self, IdError> {
        match raw.namespace {
            Some(namespace) => Self::with_namespace(namespace, raw.name),
            None => Self::new(raw.name),
        }
    }
}

impl StreamName {
    /// A stream without a namespace: 1 to [`MAX_STREAM_NAME_BYTES`] bytes without control
    /// characters.
    pub fn new(name: impl AsRef<str>) -> Result<Self, IdError> {
        let name = name.as_ref();
        validate(STREAM_NAME, name, printable)?;
        Ok(Self {
            namespace: None,
            name: Arc::from(name),
        })
    }

    /// A stream inside `namespace`; both parts follow the rules of [`StreamName::new`].
    pub fn with_namespace(
        namespace: impl AsRef<str>,
        name: impl AsRef<str>,
    ) -> Result<Self, IdError> {
        Ok(Self {
            namespace: Some(checked_namespace(namespace.as_ref())?),
            ..Self::new(name)?
        })
    }

    /// The namespace, if any.
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    /// The name within the namespace.
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl fmt::Display for StreamName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.namespace {
            Some(namespace) => write!(f, "{namespace}.{}", self.name),
            None => f.write_str(&self.name),
        }
    }
}

/// `namespace` checked as a stream's namespace, under the rules of [`StreamName::new`].
fn checked_namespace(namespace: &str) -> Result<Arc<str>, IdError> {
    validate(STREAM_NAMESPACE, namespace, printable)?;
    Ok(Arc::from(namespace))
}

/// A logical destination table: its stream's namespace, if the stream has one, then the stream's
/// name and a segment for each level of child tables below the stream's table.
///
/// A path outside any namespace is stored as its segments, `["orders","lines"]`; one in a
/// namespace as `{"namespace":"shop","segments":["items","tags"]}`. Each path has that one
/// form, and no other is read.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TablePath {
    namespace: Option<Arc<str>>,
    segments: Vec<Arc<str>>,
}

impl TablePath {
    /// Validates `segments` as the path of a table outside any namespace: at least one segment,
    /// each of 1 to [`MAX_TABLE_PATH_SEGMENT_BYTES`] bytes without control characters.
    pub fn new<S: AsRef<str>>(segments: impl IntoIterator<Item = S>) -> Result<Self, IdError> {
        let segments = checked_segments(segments)?;
        if segments.is_empty() {
            return Err(IdError::Empty { kind: "table path" });
        }
        Ok(Self {
            namespace: None,
            segments,
        })
    }

    /// Validates `segments` as the path of a table in `namespace`, a stream's namespace under
    /// the rules of [`StreamName::with_namespace`], the segments under those of
    /// [`TablePath::new`].
    pub fn with_namespace<S: AsRef<str>>(
        namespace: impl AsRef<str>,
        segments: impl IntoIterator<Item = S>,
    ) -> Result<Self, IdError> {
        Ok(Self {
            namespace: Some(checked_namespace(namespace.as_ref())?),
            ..Self::new(segments)?
        })
    }

    /// The path of `stream`'s own table: the stream's namespace, if it has one, and its name.
    ///
    /// Streams shown alike, as `public."a.b"` and `"public.a".b` are, have tables of two paths.
    pub fn of(stream: &StreamName) -> Self {
        Self {
            namespace: stream.namespace.clone(),
            segments: vec![Arc::clone(&stream.name)],
        }
    }

    /// The path of the child table `levels` below this table, in its namespace, each level a
    /// segment under the rules of [`TablePath::new`].
    pub fn child<S: AsRef<str>>(
        &self,
        levels: impl IntoIterator<Item = S>,
    ) -> Result<Self, IdError> {
        let mut segments = self.segments.clone();
        segments.extend(checked_segments(levels)?);
        Ok(Self {
            namespace: self.namespace.clone(),
            segments,
        })
    }

    /// The namespace of the table's stream, if the stream has one.
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    /// The stream whose table this is, or whose table it is below: the path's namespace and its
    /// first segment, where that is a stream's name.
    pub fn stream(&self) -> Option<StreamName> {
        let name = StreamName::new(self.segments.first()?).ok()?;
        Some(StreamName {
            namespace: self.namespace.clone(),
            ..name
        })
    }

    /// The path's segments, the stream's name first; a namespace is not one of them.
    pub fn segments(&self) -> impl Iterator<Item = &str> {
        self.segments.iter().map(AsRef::as_ref)
    }
}

/// Each of `segments` checked as a table path's segment.
fn checked_segments<S: AsRef<str>>(
    segments: impl IntoIterator<Item = S>,
) -> Result<Vec<Arc<str>>, IdError> {
    let mut checked = Vec::new();
    for segment in segments {
        let segment = segment.as_ref();
        validate(TABLE_PATH_SEGMENT, segment, printable)?;
        checked.push(Arc::from(segment));
    }
    Ok(checked)
}

impl fmt::Display for TablePath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(namespace) = &self.namespace {
            write!(f, "{namespace}.")?;
        }
        let joined: Vec<&str> = self.segments().collect();
        f.write_str(&joined.join("/"))
    }
}

impl Serialize for TablePath {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Some(namespace) = &self.namespace else {
            return serializer.collect_seq(self.segments());
        };
        let segments: Vec<&str> = self.segments().collect();
        let mut path = serializer.serialize_struct("TablePath", 2)?;
        path.serialize_field("namespace", namespace.as_ref())?;
        path.serialize_field("segments", &segments)?;
        path.end()
    }
}

impl<'de> Deserialize<'de> for TablePath {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(PathVisitor)
    }
}

/// Reads a [`TablePath`] from its one form: an array of segments, or an object of a namespace
/// and segments.
struct PathVisitor;

/// A [`TablePath`] in a namespace as stored, validated before it becomes one.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Namespaced {
    namespace: String,
    segments: Vec<String>,
}

impl<'de> Visitor<'de> for PathVisitor {
    type Value = TablePath;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a table path: its segments, or its namespace and segments")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, segments: A) -> Result<TablePath, A::Error> {
        let segments = Vec::<String>::deserialize(SeqAccessDeserializer::new(segments))?;
        TablePath::new(segments).map_err(de::Error::custom)
    }

    fn visit_map<A: MapAccess<'de>>(self, path: A) -> Result<TablePath, A::Error> {
        let path = Namespaced::deserialize(MapAccessDeserializer::new(path))?;
        TablePath::with_namespace(path.namespace, path.segments).map_err(de::Error::custom)
    }
}

macro_rules! counter_id {
    ($(#[$doc:meta])* $name:ident($int:ty)) => {
        $(#[$doc])*
        #[derive(
            Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        pub struct $name(pub $int);

        impl $name {
            /// The value after this one, unless this one is the largest.
            #[must_use]
            pub fn next(self) -> Option<Self> {
                self.0.checked_add(1).map(Self)
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

counter_id!(
    /// Identifies a sealed range of one partition's data within a load.
    SegmentId(u64)
);
counter_id!(
    /// The fencing token incremented at every destination open.
    Epoch(u64)
);
counter_id!(
    /// The version of a table's schema; starts at 1 and grows with each applied change.
    SchemaVersion(u32)
);
counter_id!(
    /// Identifies the hidden table generation a `replace` stream fills.
    GenerationId(u64)
);
