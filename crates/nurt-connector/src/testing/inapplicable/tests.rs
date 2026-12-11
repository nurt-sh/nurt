use super::Inapplicable;
use crate::spec::Role;
use crate::testing::Reason;

/// Each reason of fixed words, and the words a report prints for it.
const WORDS: [(Inapplicable, &str); 23] = [
    (
        Inapplicable::Unbounded,
        "every stream plans an unbounded partition, as one that declares no partitions does",
    ),
    (
        Inapplicable::NoStreamOnDemand,
        "no stream checkpoints on demand",
    ),
    (
        Inapplicable::NoAcknowledgedPositions,
        "the source does not tell where it stands",
    ),
    (
        Inapplicable::NoChangeOrIncrementalStream,
        "the source reads no stream as changes or incrementally",
    ),
    (Inapplicable::NoReplace, "the destination cannot replace"),
    (Inapplicable::NoMerge, "the destination cannot merge"),
    (
        Inapplicable::NoSchemaChange,
        "the destination declares no schema change the clause checks",
    ),
    (
        Inapplicable::NoChangeMerge,
        "the destination merges no change stream",
    ),
    (
        Inapplicable::NoDelete,
        "the destination removes no rows a change stream deletes",
    ),
    (
        Inapplicable::NoPartialUpdate,
        "the destination keeps no column an update leaves unchanged",
    ),
    (Inapplicable::NoHistory, "the destination keeps no history"),
    (Inapplicable::NoTableDrop, "the destination drops no tables"),
    (
        Inapplicable::OneWriter,
        "the destination runs one writer at a time",
    ),
    (
        Inapplicable::AlsoServes(Role::Source),
        "the connector serves the source role too",
    ),
    (
        Inapplicable::AlsoServes(Role::Destination),
        "the connector serves the destination role too",
    ),
    (Inapplicable::NoLimits, "the connector declares no limits"),
    (
        Inapplicable::GrantsCredit,
        "a destination grants credit, and spends none",
    ),
    (
        Inapplicable::NoReadMode,
        "the source has no stream that is read in any mode",
    ),
    (
        Inapplicable::NoWriteMode,
        "the destination declares no write mode",
    ),
    (
        Inapplicable::Keyless,
        "the inputs name no key and no change time",
    ),
    (
        Inapplicable::Unfiltered,
        "the transform does not filter, or declares no columns its filter reads",
    ),
    (Inapplicable::NoBound, "the transform declares no bound"),
    (Inapplicable::NoLineage, "the transform declares no lineage"),
];

#[test]
fn each_reason_prints_the_words_reports_have_printed() {
    for (reason, words) in WORDS {
        assert_eq!(reason.to_string(), words, "{reason:?}");
    }
}

#[test]
fn a_reason_in_a_connectors_words_prints_them_cut_and_shown_as_a_reason() {
    let said = "this connector does not serve the source role\u{1b}[2J";
    for reason in [
        Inapplicable::Unserved(Reason::new(said)),
        Inapplicable::Unexceeded(Reason::new(said)),
    ] {
        assert_eq!(reason.to_string(), Reason::new(said).as_str());
        assert!(!reason.to_string().contains('\u{1b}'), "{reason}");
    }
    let long = "x".repeat(10_000);
    let reason = Inapplicable::Unserved(Reason::new(&long));
    assert!(reason.to_string().len() <= crate::testing::REASON_BYTES);
}
