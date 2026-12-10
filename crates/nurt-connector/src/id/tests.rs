use proptest::prelude::*;

use super::{ConnectorId, Epoch, IdError, PartitionId, PipelineId, StreamName, TablePath};
use crate::LimitExceeded;
use crate::limits::{
    MAX_CONNECTOR_ID_BYTES, MAX_PARTITION_ID_BYTES, MAX_PIPELINE_ID_BYTES, MAX_STREAM_NAME_BYTES,
    MAX_TABLE_PATH_SEGMENT_BYTES,
};

#[test]
fn text_ids_accept_values_at_their_length_limit() {
    let longest = "x".repeat(128);
    assert_eq!(
        PipelineId::parse(longest.clone()).unwrap().as_str(),
        longest
    );
}

/// Each identifier's refusal of `text`, by the kind its refusal names.
type Parse = fn(&str) -> Result<(), IdError>;

#[test]
fn every_identifier_is_held_to_its_limit_and_one_past_it_is_refused_naming_the_limit() {
    let parsers: [(&str, usize, Parse); 6] = [
        ("pipeline id", MAX_PIPELINE_ID_BYTES, |text| {
            PipelineId::parse(text).map(drop)
        }),
        ("connector id", MAX_CONNECTOR_ID_BYTES, |text| {
            ConnectorId::parse(text).map(drop)
        }),
        ("partition id", MAX_PARTITION_ID_BYTES, |text| {
            PartitionId::parse(text).map(drop)
        }),
        ("stream name", MAX_STREAM_NAME_BYTES, |text| {
            StreamName::with_namespace("public", text).map(drop)
        }),
        ("stream namespace", MAX_STREAM_NAME_BYTES, |text| {
            StreamName::with_namespace(text, "orders").map(drop)
        }),
        ("table path segment", MAX_TABLE_PATH_SEGMENT_BYTES, |text| {
            TablePath::new(["orders", text]).map(drop)
        }),
    ];
    for (kind, most, parse) in parsers {
        assert_eq!(parse(&"x".repeat(most)), Ok(()), "{kind}");
        let refused = parse(&"x".repeat(most + 1)).unwrap_err();
        let name = format!("{kind} bytes");
        let IdError::TooLong { kind: said, limit } = refused else {
            panic!("{kind}: {refused:?}");
        };
        assert_eq!(
            (said, limit.name, limit.limit, limit.actual),
            (
                kind,
                name.as_str(),
                u64::try_from(most).unwrap(),
                u64::try_from(most + 1).unwrap()
            )
        );
        assert_eq!(
            refused.limit(),
            Some(limit),
            "{kind}: a refusal for length says its limit"
        );
    }
    assert_eq!((MAX_PARTITION_ID_BYTES, MAX_STREAM_NAME_BYTES), (256, 256));
    assert_eq!((MAX_PIPELINE_ID_BYTES, MAX_CONNECTOR_ID_BYTES), (128, 128));
    let other = [
        PartitionId::parse("").unwrap_err(),
        PartitionId::parse("a\nb").unwrap_err(),
    ];
    for refused in other {
        assert_eq!(refused.limit(), None, "{refused:?}");
    }
}

#[test]
fn text_ids_accept_their_alphabets() {
    assert_eq!(
        PipelineId::parse("orders-prod_2.v1").unwrap().as_str(),
        "orders-prod_2.v1"
    );
    assert_eq!(
        ConnectorId::parse("sh.nurt.postgres").unwrap().to_string(),
        "sh.nurt.postgres"
    );
    assert_eq!(
        PartitionId::parse("ctid 0..1000 ✓").unwrap().as_str(),
        "ctid 0..1000 ✓"
    );
    assert_eq!(PartitionId::whole(), PartitionId::parse("whole").unwrap());
}

#[test]
fn text_ids_reject_what_their_alphabets_exclude() {
    let cases = [
        (
            PipelineId::parse("").unwrap_err(),
            IdError::Empty {
                kind: "pipeline id",
            },
        ),
        (
            PipelineId::parse("orders prod").unwrap_err(),
            IdError::InvalidChar {
                kind: "pipeline id",
                character: ' ',
            },
        ),
        (
            PipelineId::parse("x".repeat(129)).unwrap_err(),
            IdError::TooLong {
                kind: "pipeline id",
                limit: LimitExceeded::new("pipeline id bytes", 128_u64, 129_u64),
            },
        ),
        (
            ConnectorId::parse("sh.Nurt").unwrap_err(),
            IdError::InvalidChar {
                kind: "connector id",
                character: 'N',
            },
        ),
        (
            PartitionId::parse("a\nb").unwrap_err(),
            IdError::InvalidChar {
                kind: "partition id",
                character: '\n',
            },
        ),
    ];
    for (actual, expected) in cases {
        assert_eq!(actual, expected);
    }
}

#[test]
fn identifiers_refuse_characters_that_hide_or_reorder_what_is_around_them() {
    for hidden in [
        '\u{202e}',
        '\u{200b}',
        '\u{feff}',
        '\u{2028}',
        '\u{e0041}',
        '\u{a0}',
    ] {
        let name = format!("orders{hidden}");
        let refused = IdError::InvalidChar {
            kind: "stream name",
            character: hidden,
        };
        assert_eq!(StreamName::new(&name).unwrap_err(), refused, "{hidden:?}");
        assert!(PartitionId::parse(&name).is_err(), "{hidden:?}");
        assert!(TablePath::new([name.as_str()]).is_err(), "{hidden:?}");
    }
    assert!(StreamName::new("zamówienia ze sklepu").is_ok());
}

#[test]
fn a_refusal_quotes_the_character_it_refuses_as_the_sdk_quotes_a_name() {
    for character in [
        '"', ' ', '\u{202e}', '\u{200b}', '\u{a0}', '\u{2028}', '\u{1b}',
    ] {
        let said = PipelineId::parse(format!("a{character}"))
            .unwrap_err()
            .to_string();
        let quoted = crate::in_quotes(character);
        assert!(said.contains(&quoted), "{quoted} in {said}");
        if crate::text::deceives(character) {
            assert!(!said.contains(character), "{character:?} raw in {said:?}");
        }
    }
}

#[test]
fn ids_deserialize_only_when_valid() {
    let valid: PipelineId = serde_json::from_str("\"orders\"").unwrap();
    assert_eq!(valid.as_str(), "orders");
    assert!(serde_json::from_str::<PipelineId>("\"has space\"").is_err());
    assert!(serde_json::from_str::<TablePath>("[]").is_err());
}

#[test]
fn stream_names_deserialize_only_when_valid() {
    let valid = StreamName::with_namespace("public", "orders").unwrap();
    let json = serde_json::to_string(&valid).unwrap();
    assert_eq!(serde_json::from_str::<StreamName>(&json).unwrap(), valid);
    for invalid in [
        r#"{"namespace":null,"name":""}"#,
        r#"{"namespace":"","name":"orders"}"#,
        r#"{"namespace":null,"name":"\u001b[31m"}"#,
    ] {
        assert!(
            serde_json::from_str::<StreamName>(invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn stream_names_display_with_their_namespace() {
    assert_eq!(StreamName::new("orders").unwrap().to_string(), "orders");
    let qualified = StreamName::with_namespace("public", "orders").unwrap();
    assert_eq!(qualified.to_string(), "public.orders");
    assert_eq!(qualified.namespace(), Some("public"));
    assert_eq!(qualified.name(), "orders");
    assert!(StreamName::with_namespace("", "orders").is_err());
}

#[test]
fn table_paths_need_at_least_one_valid_segment() {
    assert_eq!(
        TablePath::new(["orders", "items"]).unwrap().to_string(),
        "orders/items"
    );
    assert_eq!(
        TablePath::new(Vec::<&str>::new()).unwrap_err(),
        IdError::Empty { kind: "table path" }
    );
    assert!(TablePath::new(["orders", ""]).is_err());
}

#[test]
fn a_table_path_segment_holds_its_deepest_keys_of_the_most_bytes_each_escaped_and_joined() {
    let keys = usize::try_from(nurt_wire::limits::NESTING_DEPTH).unwrap();
    let key = "\\.".repeat(crate::limits::MAX_TABLE_PATH_KEY_BYTES);
    let longest = vec![key; keys].join(".");
    assert_eq!(longest.len(), MAX_TABLE_PATH_SEGMENT_BYTES);
    assert!(TablePath::new(["orders", longest.as_str()]).is_ok());
    let longer = format!("{longest}k");
    assert!(TablePath::new(["orders", longer.as_str()]).is_err());
}

#[test]
fn counters_advance_by_one_and_never_past_their_largest() {
    assert_eq!(Epoch(u64::MAX).next(), None);
    assert_eq!(Epoch(4).next(), Some(Epoch(5)));
}

/// A table path segment: any text a reader is shown as it is.
fn segment() -> impl Strategy<Value = String> {
    "[\\p{L}\\p{N}\\p{P}\\p{S} ]{1,20}".prop_filter("shown as it is", |segment| {
        !segment.chars().any(crate::text::deceives)
    })
}

proptest! {
    #[test]
    fn parsed_ids_round_trip_through_json(text in "[A-Za-z0-9._-]{1,128}") {
        let id = PipelineId::parse(&text).unwrap();
        let json = serde_json::to_string(&id).unwrap();
        prop_assert_eq!(&json, &serde_json::to_string(&text).unwrap());
        prop_assert_eq!(serde_json::from_str::<PipelineId>(&json).unwrap(), id);
    }

    #[test]
    fn table_paths_round_trip_through_json(segments in proptest::collection::vec(segment(), 1..5)) {
        let path = TablePath::new(&segments).unwrap();
        let json = serde_json::to_string(&path).unwrap();
        prop_assert_eq!(serde_json::from_str::<TablePath>(&json).unwrap(), path);
    }
}

#[test]
fn a_stream_name_lacking_any_member_it_writes_is_refused() {
    for name in [
        StreamName::new("orders").unwrap(),
        StreamName::with_namespace("public", "orders").unwrap(),
    ] {
        nurt_testkit::required::every_member_required::<StreamName>(
            &serde_json::to_value(&name).unwrap(),
        );
    }
}
