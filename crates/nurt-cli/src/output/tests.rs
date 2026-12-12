use nurt::{Code, ErrorKind, ErrorReport, Origin};

use super::one_line;

fn report(origin: Origin, hint: Option<&str>) -> ErrorReport {
    ErrorReport {
        kind: ErrorKind::Config,
        origin,
        stream: None,
        code: None,
        connector_code: None,
        connector_hint: hint.map(str::to_owned),
        message: "discovering the catalog: the source failed".to_owned(),
        causes: vec!["the schema is not listed".to_owned()],
        retryable: false,
    }
}

#[test]
fn the_line_said_off_a_terminal_ends_in_the_connector_s_hint_as_its_side_s() {
    let message = "discovering the catalog: the source failed";
    for (origin, said) in [
        (Origin::Source, "the source's hint"),
        (Origin::Destination, "the destination's hint"),
    ] {
        let line = one_line(message, &report(origin, Some("list fewer schemas")));
        assert_eq!(
            line,
            format!("{message}: the schema is not listed; {said}: list fewer schemas")
        );
    }
    let unhinted = one_line(message, &report(Origin::Source, None));
    assert_eq!(unhinted, format!("{message}: the schema is not listed"));
}

/// Each code is said under who gave it, the connector's beside its hint, as the full layout
/// says them.
#[test]
fn the_line_said_off_a_terminal_names_each_code_by_who_gave_it() {
    let message = "discovering the catalog: the source failed";
    let mut coded = report(Origin::Source, Some("list fewer schemas"));
    coded.connector_code = Some("schema_missing".to_owned());
    coded.code = Some(Code::new("connector_failed"));
    assert_eq!(
        one_line(message, &coded),
        format!(
            "{message}: the schema is not listed; the source's code: schema_missing; the \
             source's hint: list fewer schemas; the host's code: connector_failed"
        )
    );
    let mut engine = report(Origin::Engine, None);
    engine.code = Some(Code::new("state_invalid"));
    engine.causes = Vec::new();
    assert_eq!(
        one_line(message, &engine),
        format!("{message}; the engine's code: state_invalid")
    );
}
