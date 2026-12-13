use super::{
    BATCH_ROWS, BATCH_VALUES, CATALOG_BYTES, CONFIG_BYTES, CONTROL_MESSAGE_BYTES,
    CONTROL_STRING_BYTES, CURSOR_BYTES, FRAME_BYTES, JSON_PUSH_BYTES, Limit, MAX_ACKNOWLEDGEABLE,
    MAX_ERROR_CAUSES, MAX_RESERVED_BYTES, MAX_RESERVED_PREFIXES, MAX_RESERVED_WORDS,
    MIN_BATCH_ROWS, MIN_IDENTIFIER_LEN, NESTING_DEPTH, SCHEMA_BYTES, SCHEMA_COLUMNS,
    SENT_CAUSE_BYTES, SENT_HINT_BYTES, SENT_SUBJECT_BYTES, STATE_BYTES,
};
use crate::Limits;

#[test]
fn the_acknowledgeable_positions_have_their_specified_value() {
    assert_eq!(MAX_ACKNOWLEDGEABLE, 1 << 18);
}

#[test]
fn the_causes_an_error_sends_take_a_control_string_together_and_no_more() {
    let causes = u64::try_from(MAX_ERROR_CAUSES).expect("fits");
    assert_eq!(SENT_CAUSE_BYTES * causes, CONTROL_STRING_BYTES);
}

#[test]
fn the_hint_an_error_sends_takes_an_eighth_of_a_control_string_as_each_cause_does() {
    assert_eq!(SENT_HINT_BYTES * 8, CONTROL_STRING_BYTES);
}

#[test]
fn the_subject_an_error_sends_takes_an_eighth_of_a_control_string_as_its_hint_does() {
    assert_eq!(SENT_SUBJECT_BYTES * 8, CONTROL_STRING_BYTES);
}

/// The words of the comment above the line of the catalog's protocol file that is
/// `declaration`, as one line.
fn documented(declaration: &str) -> String {
    let proto = include_str!("../../../nurt-wire/proto/nurt/connector/v1/catalog.proto");
    let lines: Vec<&str> = proto.lines().collect();
    let at = lines
        .iter()
        .position(|line| line.trim() == declaration)
        .unwrap_or_else(|| panic!("`{declaration}` is declared"));
    let mut comment: Vec<&str> = lines[..at]
        .iter()
        .rev()
        .take_while(|line| line.trim_start().starts_with("//"))
        .copied()
        .collect();
    comment.reverse();
    comment
        .iter()
        .flat_map(|line| line.split_whitespace())
        .filter(|word| *word != "//")
        .collect::<Vec<_>>()
        .join(" ")
}

#[test]
fn the_protocol_states_the_bounds_of_a_destinations_identifiers_and_writers() {
    let max_len = documented("uint32 max_len = 2;");
    assert!(
        max_len.contains(&format!("from {MIN_IDENTIFIER_LEN} to {}", u16::MAX)),
        "{max_len:?}"
    );
    let words = documented("repeated string reserved = 4;");
    let prefixes = documented("repeated string reserved_table_prefixes = 5;");
    for (comment, most) in [
        (words, MAX_RESERVED_WORDS),
        (prefixes, MAX_RESERVED_PREFIXES),
    ] {
        let bound = format!("at most {most}, each of 1 to {MAX_RESERVED_BYTES} bytes");
        assert!(comment.contains(&bound), "{bound:?} is not in {comment:?}");
    }
    let writers = documented("uint32 max_parallel_writers = 8;");
    assert!(
        writers.contains(&format!("from 1 to {}", u16::MAX)),
        "{writers:?}"
    );
}

#[test]
fn the_protocol_s_limits_are_what_a_host_agrees_unless_it_lowers_them() {
    let agreed = Limits::default();
    let named = [
        (FRAME_BYTES, agreed.frame_bytes),
        (BATCH_ROWS, agreed.batch_rows),
        (BATCH_VALUES, agreed.batch_values),
        (SCHEMA_COLUMNS, agreed.schema_columns),
        (NESTING_DEPTH, agreed.nesting_depth),
        (SCHEMA_BYTES, agreed.schema_bytes),
        (JSON_PUSH_BYTES, agreed.json_push_bytes),
        (CURSOR_BYTES, agreed.cursor_bytes),
        (CONFIG_BYTES, agreed.config_bytes),
        (CONTROL_STRING_BYTES, agreed.control_string_bytes),
        (CATALOG_BYTES, agreed.catalog_bytes),
        (STATE_BYTES, agreed.state_bytes),
        (CONTROL_MESSAGE_BYTES, agreed.control_message_bytes),
    ];
    for (constant, limit) in named {
        assert_eq!(constant, limit);
    }
    assert_eq!(Limit::BatchRows.name(), "batch rows");
}

#[test]
fn a_configuration_s_schema_bounds_a_field_by_a_limit_of_the_protocol() {
    #[derive(schemars::JsonSchema)]
    struct Config {
        #[schemars(range(min = MIN_BATCH_ROWS, max = BATCH_ROWS))]
        _batch_rows: std::num::NonZeroU32,
    }
    let schema = serde_json::to_value(schemars::schema_for!(Config)).expect("serializes");
    let field = &schema["properties"]["_batch_rows"];
    assert_eq!(field["maximum"], BATCH_ROWS, "{schema}");
    assert_eq!(field["minimum"], MIN_BATCH_ROWS, "{schema}");
}
