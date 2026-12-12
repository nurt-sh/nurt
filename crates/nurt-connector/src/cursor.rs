//! Cursors: a partition's resume position, opaque to the engine.

#[cfg(test)]
mod tests;

use base64::Engine as _;
use base64::display::Base64Display;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::error::Category;

use crate::codes;
use crate::error::{ConnectorError, Result, ResultExt};
use nurt_wire::limits::{CURSOR_BYTES, count};
use nurt_wire::{Limit, Refusal};

/// A partition's resume position: versioned bytes only the connector interprets.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Cursor {
    version: u16,
    bytes: Bytes,
}

impl Cursor {
    /// A cursor of `bytes` in the connector's format `version`, at most
    /// [`CURSOR_BYTES`](nurt_wire::limits::CURSOR_BYTES).
    ///
    /// The bytes are copied into an allocation of their own: a cursor waits for its commit, and
    /// must not keep the message or buffer it was cut from alive meanwhile.
    pub fn new(version: u16, bytes: &[u8]) -> Result<Self> {
        admit(bytes.len())?;
        Ok(Self {
            version,
            bytes: Bytes::copy_from_slice(bytes),
        })
    }

    /// Encodes `value` as JSON in format `version`.
    pub fn encode<T: Serialize>(version: u16, value: &T) -> Result<Self> {
        Ok(Self::encode_within(version, value, CURSOR_BYTES)??)
    }

    /// Encodes `value` as JSON in format `version`, as [`encode`](Self::encode) does: the cursor,
    /// or the refusal of one longer than `limit` or than [`CURSOR_BYTES`], whichever is less, and
    /// an `Internal` error where it does not encode.
    pub(crate) fn encode_within<T: Serialize>(
        version: u16,
        value: &T,
        limit: u64,
    ) -> Result<std::result::Result<Self, Refusal>> {
        let json = serde_json::to_vec(value).internal("encoding a cursor")?;
        let limit = limit.min(CURSOR_BYTES);
        if let Err(refused) = nurt_wire::Limits::admit(Limit::CursorBytes, limit, count(json.len()))
        {
            return Ok(Err(refused));
        }
        Self::new(version, &json).map(Ok)
    }

    /// Decodes a cursor written by [`Cursor::encode`] in format `version`.
    ///
    /// A cursor in another format is a [`Config`](crate::ConnectorErrorKind::Config) error with
    /// code [`codes::CURSOR_VERSION`], never a silent restart. One in its format that does not
    /// decode as a `T` is a [`Data`](crate::ConnectorErrorKind::Data) error coded
    /// [`codes::CURSOR_INVALID`], saying where and how it fails and quoting nothing of it: its
    /// bytes hold the values and the keys the source read.
    pub fn decode<T: DeserializeOwned>(&self, version: u16) -> Result<T> {
        if self.version != version {
            let message = format!(
                "cursor is format {}; this connector reads format {version}",
                self.version
            );
            return Err(ConnectorError::config(message).with_code(codes::CURSOR_VERSION));
        }
        serde_json::from_slice(&self.bytes).map_err(|error| undecodable(&error, version))
    }

    /// The connector's format version.
    pub fn version(&self) -> u16 {
        self.version
    }

    /// The encoded position.
    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}

/// The refusal of a cursor in format `version` that `error`, serde's, says does not decode: its
/// kind of fault and where, and none of serde's words, which quote what the cursor holds.
fn undecodable(error: &serde_json::Error, version: u16) -> ConnectorError {
    let fault = match error.classify() {
        Category::Syntax => "it is not JSON",
        Category::Eof => "its JSON ends early",
        Category::Data => "its JSON is no cursor of the format",
        Category::Io => "it could not be read",
    };
    let at = format!("at line {} column {}", error.line(), error.column());
    let message = format!("a cursor of format {version} does not decode: {fault}, {at}");
    ConnectorError::data(message).with_code(codes::CURSOR_INVALID)
}

/// A cursor as JSON is written: its version, then its bytes in base64.
#[derive(Serialize)]
struct WrittenCursor<'a> {
    version: u16,
    base64: Base64<'a>,
}

/// A cursor as JSON is read: its version and its decoded bytes, and no other member.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EncodedCursor {
    version: u16,
    base64: Decoded,
}

/// A cursor's bytes, written as base64 into the writer of the JSON that holds them.
struct Base64<'a>(&'a [u8]);

impl Serialize for Base64<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(&Base64Display::new(self.0, &STANDARD))
    }
}

/// A cursor's bytes, decoded from the JSON text that holds them in base64.
struct Decoded(Vec<u8>);

impl<'de> Deserialize<'de> for Decoded {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        deserializer.deserialize_str(DecodedVisitor)
    }
}

struct DecodedVisitor;

impl serde::de::Visitor<'_> for DecodedVisitor {
    type Value = Decoded;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a cursor's bytes in base64")
    }

    fn visit_str<E: serde::de::Error>(self, text: &str) -> std::result::Result<Decoded, E> {
        STANDARD.decode(text).map(Decoded).map_err(E::custom)
    }
}

impl Serialize for Cursor {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        WrittenCursor {
            version: self.version,
            base64: Base64(&self.bytes),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Cursor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let EncodedCursor {
            version,
            base64: Decoded(bytes),
        } = EncodedCursor::deserialize(deserializer)?;
        admit(bytes.len()).map_err(serde::de::Error::custom)?;
        // The decoded bytes are an allocation of the cursor's own, as `new` makes one.
        Ok(Self {
            version,
            bytes: Bytes::from(bytes),
        })
    }
}

/// Admits a cursor of `len` bytes, at most [`CURSOR_BYTES`].
fn admit(len: usize) -> Result<()> {
    nurt_wire::Limits::admit(Limit::CursorBytes, CURSOR_BYTES, count(len))?;
    Ok(())
}
