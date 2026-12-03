//! Sizes and durations as a pipeline document writes them: a whole number and a unit, `512MiB`,
//! `10s`.
//!
//! A connector reads the same text in its configuration with `#[serde(with = ..)]`, and publishes
//! the same JSON Schema with `#[schemars(with = ..)]`:
//!
//! ```
//! use std::time::Duration;
//!
//! use nurt_connector::units::{DurationText, SizeText};
//!
//! #[derive(serde::Deserialize, schemars::JsonSchema)]
//! struct Config {
//!     #[serde(with = "nurt_connector::units::duration")]
//!     #[schemars(with = "DurationText")]
//!     connect: Duration,
//!     #[serde(with = "nurt_connector::units::size")]
//!     #[schemars(with = "SizeText")]
//!     buffer: u64,
//! }
//!
//! let config: Config = serde_json::from_value(serde_json::json!({
//!     "connect": "10s",
//!     "buffer": "512MiB",
//! }))?;
//! assert_eq!(config.connect, Duration::from_secs(10));
//! assert_eq!(config.buffer, 512 << 20);
//! # Ok::<(), serde_json::Error>(())
//! ```

#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::fmt;
use std::time::Duration;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::de::{self, Unexpected, Visitor};

/// Visitor methods refusing a scalar of each kind named (`bool`, `int`, `wide`, `fraction`) by its
/// kind alone, and bytes, which no document holds, always.
macro_rules! refuse {
    ($($kind:ident)*) => { $(refuse!(@ $kind);)* refuse!(@ bytes); };
    (@ bool) => {
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("a boolean"), &self))
        }
    };
    (@ int) => {
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("an integer"), &self))
        }

        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("an integer"), &self))
        }

        fn visit_i128<E: de::Error>(self, _: i128) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("an integer"), &self))
        }

        fn visit_u128<E: de::Error>(self, _: u128) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("an integer"), &self))
        }
    };
    (@ wide) => {
        fn visit_i128<E: de::Error>(self, _: i128) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("an integer beyond 64 bits"), &self))
        }

        fn visit_u128<E: de::Error>(self, _: u128) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("an integer beyond 64 bits"), &self))
        }
    };
    (@ fraction) => {
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("a fraction"), &self))
        }
    };
    (@ bytes) => {
        fn visit_bytes<E: de::Error>(self, _: &[u8]) -> Result<Self::Value, E> {
            Err(E::invalid_type(Unexpected::Other("bytes"), &self))
        }
    };
}

/// Each binary unit of a size and its bytes, largest first.
const SIZES: [(&str, u64); 5] = [
    ("TiB", 1 << 40),
    ("GiB", 1 << 30),
    ("MiB", 1 << 20),
    ("KiB", 1 << 10),
    ("B", 1),
];

/// Each unit of a duration and its nanoseconds, largest first.
const SPANS: [(&str, u128); 6] = [
    ("h", 3_600_000_000_000),
    ("m", 60_000_000_000),
    ("s", 1_000_000_000),
    ("ms", 1_000_000),
    ("us", 1_000),
    ("ns", 1),
];

/// `text`'s leading digits, none where it starts with no digit, and the unit after them.
fn split(text: &str) -> (&str, &str) {
    let digits = text.len() - text.trim_start_matches(|c: char| c.is_ascii_digit()).len();
    text.split_at(digits)
}

/// The bytes `text` says: digits and an optional binary unit (`B`, `KiB`, `MiB`, `GiB`, `TiB`).
///
/// Digits alone are bytes. Nothing else is read: no sign, no fraction, no space, no other case of
/// a unit, and a size beyond `u64` is none.
#[must_use]
pub fn parse_size(text: &str) -> Option<u64> {
    let (digits, unit) = split(text);
    let scale = match unit {
        "" => 1,
        unit => SIZES.iter().find(|(name, _)| *name == unit)?.1,
    };
    digits.parse::<u64>().ok()?.checked_mul(scale)
}

/// `bytes` in the largest binary unit that holds it exactly, which [`parse_size`] reads back.
#[must_use]
pub fn render_size(bytes: u64) -> String {
    let (name, scale) = SIZES
        .iter()
        .find(|(_, scale)| bytes != 0 && bytes.is_multiple_of(*scale))
        .copied()
        .unwrap_or(("B", 1));
    format!("{}{name}", bytes / scale)
}

/// The duration `text` says: digits and a unit (`ns`, `us`, `ms`, `s`, `m`, `h`).
///
/// A unit is required: nothing else is read, no sign, no fraction, no space, no other case of a
/// unit, and a duration beyond what [`Duration`] holds is none.
#[must_use]
pub fn parse_duration(text: &str) -> Option<Duration> {
    let (digits, unit) = split(text);
    let scale = SPANS.iter().find(|(name, _)| *name == unit)?.1;
    let nanos = digits.parse::<u128>().ok()?.checked_mul(scale)?;
    let secs = u64::try_from(nanos / 1_000_000_000).ok()?;
    let rest = u32::try_from(nanos % 1_000_000_000).ok()?;
    Some(Duration::new(secs, rest))
}

/// `duration` in the largest unit that holds it exactly, which [`parse_duration`] reads back.
#[must_use]
pub fn render_duration(duration: Duration) -> String {
    let nanos = duration.as_nanos();
    let (name, scale) = SPANS
        .iter()
        .find(|(_, scale)| nanos != 0 && nanos.is_multiple_of(*scale))
        .copied()
        .unwrap_or(("s", 1_000_000_000));
    format!("{}{name}", nanos / scale)
}

/// The JSON Schema of a size, for `#[schemars(with = "SizeText")]`: a whole number of bytes, or
/// digits and a binary unit.
#[derive(Clone, Copy, Debug)]
pub struct SizeText;

impl JsonSchema for SizeText {
    fn schema_name() -> Cow<'static, str> {
        "Size".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "Bytes: a whole number, or digits and one of B, KiB, MiB, GiB, TiB.",
            "anyOf": [
                { "type": "integer", "minimum": 0 },
                { "type": "string", "pattern": "^[0-9]{1,20}(B|KiB|MiB|GiB|TiB)?$" }
            ]
        })
    }
}

/// The JSON Schema of a duration, for `#[schemars(with = "DurationText")]`: digits and a unit.
#[derive(Clone, Copy, Debug)]
pub struct DurationText;

impl JsonSchema for DurationText {
    fn schema_name() -> Cow<'static, str> {
        "Duration".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "description": "A duration: digits and one of ns, us, ms, s, m, h.",
            "type": "string",
            "pattern": "^[0-9]{1,29}(ns|us|ms|s|m|h)$"
        })
    }
}

/// Reads a size, never quoting what it refuses.
struct Sized;

impl Visitor<'_> for Sized {
    type Value = u64;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a size such as 512MiB")
    }

    fn visit_u64<E: de::Error>(self, bytes: u64) -> Result<u64, E> {
        Ok(bytes)
    }

    fn visit_i64<E: de::Error>(self, bytes: i64) -> Result<u64, E> {
        u64::try_from(bytes)
            .map_err(|_| E::invalid_value(Unexpected::Other("a negative number"), &self))
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<u64, E> {
        parse_size(text).ok_or_else(|| E::invalid_value(Unexpected::Other("text"), &self))
    }

    refuse!(bool wide fraction);
}

/// Reads a duration, never quoting what it refuses.
struct Spanned;

impl Visitor<'_> for Spanned {
    type Value = Duration;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a duration such as 10s")
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Duration, E> {
        parse_duration(text).ok_or_else(|| E::invalid_value(Unexpected::Other("text"), &self))
    }

    refuse!(bool int fraction);
}

/// A size as a document writes it, for `#[serde(with = "nurt_connector::units::size")]` on a
/// `u64` of bytes.
///
/// Reads a whole number of bytes or the text [`parse_size`] reads, and writes the text
/// [`render_size`] makes. Pair it with `#[schemars(with = "SizeText")]`.
///
/// A refusal says what was expected and the kind of what was found (`text`, `a negative number`,
/// `a fraction`), never the value. [`size::option`] is the form for an `Option<u64>`.
pub mod size {
    use serde::{Deserialize, Deserializer, Serialize as _, Serializer};

    use super::{Sized, render_size};

    /// A size a document holds.
    struct Size(u64);

    impl<'de> Deserialize<'de> for Size {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserializer.deserialize_any(Sized).map(Self)
        }
    }

    /// Writes `value` as the text [`render_size`] makes.
    ///
    /// # Errors
    ///
    /// The serializer's own.
    pub fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        render_size(*value).serialize(serializer)
    }

    /// Reads a whole number of bytes or the text [`parse_size`](super::parse_size) reads.
    ///
    /// # Errors
    ///
    /// A refusal naming what was expected and the kind of what was found, never the value.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        Size::deserialize(deserializer).map(|Size(bytes)| bytes)
    }

    /// An optional size, for `#[serde(default, with = "nurt_connector::units::size::option")]`
    /// on an `Option<u64>`: an absent or null field is `None`.
    pub mod option {
        use serde::{Deserialize, Deserializer, Serialize as _, Serializer};

        use super::{Size, render_size};

        /// Writes `value` as the text [`render_size`] makes, or null for none.
        ///
        /// # Errors
        ///
        /// The serializer's own.
        pub fn serialize<S: Serializer>(
            value: &Option<u64>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            value.map(render_size).serialize(serializer)
        }

        /// Reads a size as [`deserialize`](super::deserialize) does, or null for none.
        ///
        /// # Errors
        ///
        /// A refusal naming what was expected and the kind of what was found, never the value.
        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<u64>, D::Error> {
            let size = Option::<Size>::deserialize(deserializer)?;
            Ok(size.map(|Size(bytes)| bytes))
        }
    }
}

/// A duration as a document writes it, for `#[serde(with = "nurt_connector::units::duration")]`
/// on a [`Duration`].
///
/// Reads the text [`parse_duration`] reads, and writes the text [`render_duration`] makes. A number
/// is refused, as is a boolean: a duration always carries its unit. Pair it with
/// `#[schemars(with = "DurationText")]`.
///
/// A refusal says what was expected and the kind of what was found, never the value.
/// [`duration::option`] is the form for an `Option<Duration>`.
pub mod duration {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serialize as _, Serializer};

    use super::{Spanned, render_duration};

    /// A duration a document holds.
    struct Span(Duration);

    impl<'de> Deserialize<'de> for Span {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            deserializer.deserialize_any(Spanned).map(Self)
        }
    }

    /// Writes `value` as the text [`render_duration`] makes.
    ///
    /// # Errors
    ///
    /// The serializer's own.
    pub fn serialize<S: Serializer>(value: &Duration, serializer: S) -> Result<S::Ok, S::Error> {
        render_duration(*value).serialize(serializer)
    }

    /// Reads the text [`parse_duration`](super::parse_duration) reads.
    ///
    /// # Errors
    ///
    /// A refusal naming what was expected and the kind of what was found, never the value.
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Duration, D::Error> {
        Span::deserialize(deserializer).map(|Span(duration)| duration)
    }

    /// An optional duration, for
    /// `#[serde(default, with = "nurt_connector::units::duration::option")]` on an
    /// `Option<Duration>`: an absent or null field is `None`.
    pub mod option {
        use std::time::Duration;

        use serde::{Deserialize, Deserializer, Serialize as _, Serializer};

        use super::{Span, render_duration};

        /// Writes `value` as the text [`render_duration`] makes, or null for none.
        ///
        /// # Errors
        ///
        /// The serializer's own.
        pub fn serialize<S: Serializer>(
            value: &Option<Duration>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            value.map(render_duration).serialize(serializer)
        }

        /// Reads a duration as [`deserialize`](super::deserialize) does, or null for none.
        ///
        /// # Errors
        ///
        /// A refusal naming what was expected and the kind of what was found, never the value.
        pub fn deserialize<'de, D: Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<Duration>, D::Error> {
            let span = Option::<Span>::deserialize(deserializer)?;
            Ok(span.map(|Span(duration)| duration))
        }
    }
}
