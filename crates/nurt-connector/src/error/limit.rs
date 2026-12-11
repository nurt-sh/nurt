//! A limit a size or a count passed, and the unsigned integers it takes them in.

/// A numeric limit that a value exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LimitExceeded {
    /// The limit's name: a [`Limit`](crate::limits::Limit)'s, or one the connector names its own
    /// limit by.
    pub name: &'static str,
    /// The largest allowed value.
    pub limit: u64,
    /// The value seen.
    pub actual: u64,
}

impl LimitExceeded {
    /// The limit `name`, of `limit`, that a size or a count of `actual` exceeded, each in
    /// whichever [`Unsigned`] its caller holds it: one no `u64` holds is `u64::MAX`, so it reads
    /// as beyond any limit.
    ///
    /// ```
    /// use nurt_connector::{ConnectorError, LimitExceeded};
    ///
    /// let (limit, held): (usize, usize) = (64, 100);
    /// let error = ConnectorError::exceeds(LimitExceeded::new("row bytes", limit, held));
    /// assert_eq!(error.to_string(), "row bytes is 100, over the limit of 64");
    /// ```
    ///
    /// No size or count is negative, nor a flag, so neither compiles:
    ///
    /// ```compile_fail
    /// let _ = nurt_connector::LimitExceeded::new("row bytes", 64_u64, -1_i64);
    /// ```
    ///
    /// ```compile_fail
    /// let _ = nurt_connector::LimitExceeded::new("row bytes", 64_u64, true);
    /// ```
    pub fn new(name: &'static str, limit: impl Unsigned, actual: impl Unsigned) -> Self {
        Self {
            name,
            limit: limit.saturating_into(),
            actual: actual.saturating_into(),
        }
    }
}

/// An unsigned integer a size or a count is held in, as [`LimitExceeded::new`] takes one: `u8`
/// to `u128` and `usize`, and no other, since no size or count is negative or a flag.
///
/// It is sealed: these integers have it, and nothing else may.
///
/// It is a bound, the set of integers a count is held in, not an extension trait, though it gives
/// them a method: [`saturating_into`](Self::saturating_into) converts a count between members of
/// that set, its target bounded by the same trait, so one trait names both. An `Ext` trait is
/// made to add methods to another's type, which this is not for.
pub trait Unsigned: sealed::Saturating {
    /// The count as `U`, or `U`'s largest where `U` holds less: one converted so reads as beyond
    /// whatever limit `U` holds, never as a smaller count.
    ///
    /// It is in the prelude, so a connector's arithmetic on counts of other widths converts in
    /// one call:
    ///
    /// ```
    /// use nurt_connector::prelude::*;
    ///
    /// let columns: usize = 12;
    /// let counted: u64 = columns.saturating_into();
    /// assert_eq!(counted, 12);
    /// assert_eq!(u128::MAX.saturating_into::<u64>(), u64::MAX);
    /// assert_eq!(u64::MAX.saturating_into::<usize>(), usize::MAX);
    /// ```
    #[must_use]
    fn saturating_into<U: Unsigned>(self) -> U {
        U::from_widest(self.widest())
    }
}

mod sealed {
    /// What [`Unsigned`](super::Unsigned) is sealed by: an integer the crate saturates.
    pub trait Saturating: Copy {
        /// The value as a `u128`, which holds every one.
        fn widest(self) -> u128;

        /// `value` as this integer, its largest where it holds less.
        fn from_widest(value: u128) -> Self;
    }
}

/// Makes each integer given `Unsigned`, saturating where it holds less than a `u128`.
macro_rules! unsigned {
    ($($integer:ty),*) => {$(
        impl sealed::Saturating for $integer {
            fn widest(self) -> u128 {
                // A `usize` of more than 128 bits is no platform's.
                u128::try_from(self).unwrap_or(u128::MAX)
            }

            fn from_widest(value: u128) -> Self {
                Self::try_from(value).unwrap_or(Self::MAX)
            }
        }

        impl Unsigned for $integer {}
    )*};
}

unsigned!(u8, u16, u32, u64, u128, usize);

impl From<nurt_wire::Refusal> for LimitExceeded {
    fn from(refusal: nurt_wire::Refusal) -> Self {
        Self {
            name: refusal.field.name(),
            limit: refusal.limit,
            actual: refusal.actual,
        }
    }
}
