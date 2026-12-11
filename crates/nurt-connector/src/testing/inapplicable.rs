//! Why a clause does not apply to a connector: what it declares, typed, in the words a report
//! prints.

use std::fmt;

use super::Reason;
use crate::spec::Role;

#[cfg(test)]
mod tests;

/// Why a clause does not apply to a connector, by what it declares, or what certifying it was
/// given; a test matches the variant, and a report prints its words.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Inapplicable {
    /// `S-PARTITION`: every stream plans an unbounded partition, as one that declares no
    /// partitions does.
    Unbounded,
    /// `S-BARRIER`: no stream checkpoints on demand.
    NoStreamOnDemand,
    /// `S-ACK`: the source tells no acknowledged positions, where its partitions stand outside
    /// the engine.
    NoAcknowledgedPositions,
    /// `S-ACK`: the source reads no stream as changes or incrementally.
    NoChangeOrIncrementalStream,
    /// `D-REPLACE`: the destination cannot replace.
    NoReplace,
    /// `D-MERGE` and `D-CHILDREN`: the destination cannot merge.
    NoMerge,
    /// `D-SCHEMA`: the destination declares no schema change the clause checks.
    NoSchemaChange,
    /// `D-DELETE`, `D-PARTIAL` and `D-TRUNCATE`: the destination merges no change stream.
    NoChangeMerge,
    /// `D-DELETE` and `D-TRUNCATE`: the destination removes no rows a change stream deletes.
    NoDelete,
    /// `D-PARTIAL`: the destination keeps no column an update leaves unchanged.
    NoPartialUpdate,
    /// `D-HIST`: the destination keeps no history.
    NoHistory,
    /// `D-DROP` and `D-CLEAR`: the destination drops no tables.
    NoTableDrop,
    /// `D-WRITERS`: the destination runs one writer at a time.
    OneWriter,
    /// Every clause of a role the connector does not serve: its refusal of the role, in its own
    /// words, cut and shown as a reason is.
    ///
    /// Two compare equal by those words alone, so a test matches `Unserved(_)`.
    Unserved(Reason),
    /// `P-ROLE`: the connector serves this role too, beside the role certified.
    AlsoServes(Role),
    /// `P-LIMITS`: the connector declares no limits.
    NoLimits,
    /// `P-LIMITS`: no limit the connector declares can be exceeded by this host, each said with
    /// what it declares and what this host sends at most.
    ///
    /// Two compare equal by those words alone, so a test matches `Unexceeded(_)`.
    Unexceeded(Reason),
    /// `P-CREDIT`: a destination grants credit, and spends none.
    GrantsCredit,
    /// `K-SOURCE`: the source has no stream that is read in any mode.
    NoReadMode,
    /// `K-DESTINATION`: the destination declares no write mode.
    NoWriteMode,
    /// `T-KEYS`: the inputs name no key and no change time.
    Keyless,
    /// `T-READS`: the transform declares no columns a filter reads, whether it does not filter
    /// or filters and declares none: either way nothing its filter reads is declared to check.
    Unfiltered,
    /// `T-BOUND`: the transform declares no bound.
    NoBound,
    /// `T-LINEAGE`: the transform declares no lineage.
    NoLineage,
}

impl fmt::Display for Inapplicable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let words = match self {
            Self::Unbounded => {
                "every stream plans an unbounded partition, as one that declares no partitions does"
            }
            Self::NoStreamOnDemand => "no stream checkpoints on demand",
            Self::NoAcknowledgedPositions => "the source does not tell where it stands",
            Self::NoChangeOrIncrementalStream => {
                "the source reads no stream as changes or incrementally"
            }
            Self::NoReplace => "the destination cannot replace",
            Self::NoMerge => "the destination cannot merge",
            Self::NoSchemaChange => "the destination declares no schema change the clause checks",
            Self::NoChangeMerge => "the destination merges no change stream",
            Self::NoDelete => "the destination removes no rows a change stream deletes",
            Self::NoPartialUpdate => "the destination keeps no column an update leaves unchanged",
            Self::NoHistory => "the destination keeps no history",
            Self::NoTableDrop => "the destination drops no tables",
            Self::OneWriter => "the destination runs one writer at a time",
            Self::Unserved(reason) | Self::Unexceeded(reason) => reason.as_str(),
            Self::AlsoServes(Role::Source) => "the connector serves the source role too",
            Self::AlsoServes(Role::Destination) => "the connector serves the destination role too",
            Self::NoLimits => "the connector declares no limits",
            Self::GrantsCredit => "a destination grants credit, and spends none",
            Self::NoReadMode => "the source has no stream that is read in any mode",
            Self::NoWriteMode => "the destination declares no write mode",
            Self::Keyless => "the inputs name no key and no change time",
            Self::Unfiltered => {
                "the transform does not filter, or declares no columns its filter reads"
            }
            Self::NoBound => "the transform declares no bound",
            Self::NoLineage => "the transform declares no lineage",
        };
        formatter.write_str(words)
    }
}
