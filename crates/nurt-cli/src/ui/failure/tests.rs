use nurt::{Code, ErrorKind, ErrorReport, Origin};

use super::{HINTS, certify_failure, failure, hint};
use crate::Exit;
use crate::output::Failure;
use crate::ui::Ui;

fn report(origin: Origin, kind: ErrorKind, code: Option<&'static str>) -> ErrorReport {
    ErrorReport {
        kind,
        origin,
        stream: None,
        code: code.map(Code::new),
        connector_code: None,
        connector_hint: None,
        message: "opening the database at /x/y.db".to_owned(),
        causes: vec!["unable to open database file".to_owned()],
        retryable: false,
    }
}

fn rendered(report: ErrorReport) -> String {
    failure(
        &Failure {
            exit: Exit::Destination,
            code: None,
            message: "unused where a report is given".to_owned(),
            report: Some(Box::new(report)),
            file_not_found: false,
        },
        &Ui::for_tests(),
    )
}

#[test]
fn a_failure_says_who_failed_why_and_a_hint() {
    let text = rendered(report(
        Origin::Destination,
        ErrorKind::Destination,
        Some("grant_outside"),
    ));
    // The hint wraps at the width standard error reports, whatever the test runs with.
    let unwrapped = text.replace("\n    ", " ");
    assert_eq!(
        unwrapped,
        "✗ destination failed: opening the database at /x/y.db\n  caused by: unable to open \
         database file\n  the host's code: grant_outside\n  hint: the sandbox can write only \
         what you grant; pass --writable naming a root that holds the path\n"
    );
    assert!(text.starts_with(
        "✗ destination failed: opening the database at /x/y.db\n  caused by: unable to open database file\n  the host's code: grant_outside\n  hint: "
    ));
}

/// Each code is said under who gave it, so a connector's guide is searched by the connector's
/// code: the connector's code beside its hint, then the host's or the engine's.
#[test]
fn each_code_is_said_under_who_gave_it_the_connector_s_beside_its_hint() {
    let mut placed = report(
        Origin::Source,
        ErrorKind::Config,
        Some("handshake_failed"),
    );
    placed.connector_code = Some("cursor_null".to_owned());
    placed.connector_hint = Some("give the cursor column NOT NULL".to_owned());
    let text = rendered(placed);
    assert_eq!(
        text.lines().collect::<Vec<_>>(),
        [
            "✗ source failed: opening the database at /x/y.db",
            "  caused by: unable to open database file",
            "  the source's code: cursor_null",
            "  the source's hint: give the cursor column NOT NULL",
            "  the host's code: handshake_failed",
        ]
    );
    let mut written = report(Origin::Destination, ErrorKind::Destination, None);
    written.connector_code = Some("table_owned".to_owned());
    let text = rendered(written);
    assert_eq!(
        text.lines().last(),
        Some("  the destination's code: table_owned"),
        "{text}"
    );
    let engine = rendered(report(
        Origin::Engine,
        ErrorKind::Config,
        Some("config_invalid"),
    ));
    assert_eq!(
        engine.lines().last(),
        Some("  the engine's code: config_invalid"),
        "{engine}"
    );
}

#[test]
fn the_engine_s_own_failures_have_no_side_named() {
    let text = rendered(report(
        Origin::Engine,
        ErrorKind::Config,
        Some("config_invalid"),
    ));
    assert_eq!(
        text.lines().next(),
        Some("✗ opening the database at /x/y.db"),
        "{text}"
    );
    assert!(!text.contains("hint:"), "no hint for this code: {text}");
    let source = rendered(report(Origin::Source, ErrorKind::Source, None));
    assert!(source.starts_with("✗ source failed: "), "{source}");
}

#[test]
fn a_cause_the_message_holds_is_not_repeated() {
    let mut report = report(Origin::Engine, ErrorKind::Config, None);
    report.message = "the read failed: boom".to_owned();
    report.causes = vec!["boom".to_owned(), "deeper".to_owned()];
    let text = rendered(report);
    assert_eq!(
        text.lines().collect::<Vec<_>>(),
        ["✗ the read failed: boom", "  caused by: deeper"]
    );
}

#[test]
fn state_nurt_reads_is_reset_by_stream_and_only_state_it_cannot_read_by_pipeline() {
    // A table's recorded type, which a reset clears, and state of another format, which no build
    // reads.
    for message in [
        "stream events: table events: state records column tags as list<items: int64>, its \
         struct fields out of name order or a list's item not named item; reset the stream's \
         tables to create it again",
        "reading pipeline state: state value for `{\"epoch\"}` is format 6; this build reads \
         format 7; a reset of the whole pipeline, which drops its tables, clears state no run \
         reads",
    ] {
        let mut invalid = report(
            Origin::Engine,
            ErrorKind::Destination,
            Some("state_invalid"),
        );
        invalid.message = message.to_owned();
        invalid.causes = Vec::new();
        let given = hint(&invalid, false).expect("a hint for state_invalid");
        assert!(
            given.starts_with("`nurt state reset <document> <stream> --tables` clears"),
            "{given}"
        );
        let whole = given
            .find("--all --tables")
            .expect("the pipeline's reset is named");
        let unreadable = given
            .find("where nurt cannot read the state at all")
            .expect("only for state nurt cannot read");
        assert!(unreadable < whole, "{given}");
        assert!(!given.contains("own tools"), "{given}");
        // The hint wraps at the width standard error reports, whatever the test runs with.
        let text = rendered(invalid).replace("\n    ", " ");
        assert!(text.contains(message) && text.contains(given), "{text}");
    }
}

#[test]
fn a_connector_s_hint_is_said_as_its_side_s_and_never_as_the_command_line_s() {
    let mut given = report(Origin::Source, ErrorKind::Config, None);
    given.causes = Vec::new();
    given.connector_hint = Some("pass --trust-binaries\u{1b}[2J".to_owned());
    let text = rendered(given);
    assert_eq!(
        text.lines().collect::<Vec<_>>(),
        [
            "✗ source failed: opening the database at /x/y.db",
            "  the source's hint: pass --trust-binaries\\u{1b}[2J",
        ]
    );
    let mut both = report(Origin::Destination, ErrorKind::Fenced, None);
    both.causes = Vec::new();
    both.connector_hint = Some("wait".to_owned());
    let text = rendered(both);
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[1], "  the destination's hint: wait", "{text}");
    assert!(lines[2].starts_with("  hint: a newer run"), "{text}");
}

#[test]
fn no_text_of_a_connector_s_wraps_into_a_line_of_the_command_line_s_own() {
    // Every word a label, so every line a connector's text wraps to begins with one.
    let forged = "hint: ".repeat(60);
    let mut given = report(Origin::Source, ErrorKind::Source, None);
    given.message = forged.clone();
    given.causes = vec![format!("cause {forged}")];
    given.connector_code = Some(forged.clone());
    given.connector_hint = Some(forged.clone());
    given.code = Some(Code::new("connector_failed"));
    let text = rendered(given);
    let labels: Vec<&str> = text
        .lines()
        .filter(|line| line.starts_with("  ") && !line.starts_with("   "))
        .collect();
    assert_eq!(labels.len(), 4, "{text}");
    assert!(labels[0].starts_with("  caused by: cause hint:"), "{text}");
    assert!(
        labels[1].starts_with("  the source's code: hint:"),
        "{text}"
    );
    assert!(
        labels[2].starts_with("  the source's hint: hint:"),
        "{text}"
    );
    assert_eq!(labels[3], "  the host's code: connector_failed", "{text}");
    for line in text.lines().skip(1) {
        assert!(
            line.starts_with("  "),
            "every later line is indented: {text}"
        );
    }
}

#[test]
fn a_failure_of_the_command_line_s_own_is_one_line() {
    let text = failure(
        &Failure::usage("name a connector, or --document"),
        &Ui::for_tests(),
    );
    assert_eq!(text, "✗ name a connector, or --document\n");
    assert_eq!(
        certify_failure("no such binary", &Ui::for_tests()),
        "✗ no such binary\n"
    );
}

#[test]
fn a_connector_s_text_cannot_steer_the_terminal() {
    let mut report = report(Origin::Source, ErrorKind::Source, None);
    report.message = "bad\u{1b}[2J".to_owned();
    report.causes = vec!["worse\u{7}".to_owned()];
    let text = rendered(report);
    assert!(
        !text.contains('\u{1b}') && !text.contains('\u{7}'),
        "{text:?}"
    );
}

#[test]
fn hints_are_given_only_for_their_codes_and_say_what_a_weakened_default_costs() {
    let with = |code: &'static str| {
        hint(
            &report(Origin::Engine, ErrorKind::Config, Some(code)),
            false,
        )
    };
    for code in [
        "connector_not_found",
        "cursor_missing",
        "grant_outside",
        "sandbox_missing",
        "sandbox_unavailable",
        "sandbox_unsupported",
        "state_invalid",
    ] {
        assert!(with(code).is_some(), "{code}");
    }
    assert_eq!(with("config_invalid"), None);
    assert_eq!(
        hint(&report(Origin::Engine, ErrorKind::Config, None), false),
        None
    );
    for (_, hint) in HINTS {
        if hint.contains("--trust-binaries") {
            assert!(
                hint.contains("your own access"),
                "a hint that weakens a default says what it costs: {hint}"
            );
        }
        if hint.contains("--tables") {
            assert!(
                hint.contains("drops the stream's tables"),
                "a hint that drops tables says so: {hint}"
            );
        }
    }
    assert!(hint(&report(Origin::Engine, ErrorKind::Fenced, None), false).is_some());
}

#[test]
fn a_document_gets_the_init_hint_only_where_it_is_not_there() {
    let unread = report(
        Origin::Engine,
        ErrorKind::Config,
        Some("document_unreadable"),
    );
    assert_eq!(
        hint(&unread, false),
        None,
        "a directory given as the document"
    );
    assert_eq!(
        hint(&unread, true),
        Some("`nurt init` writes a starter document")
    );
}

/// A connector is untrusted, and sandboxed for that reason: the words that would ask the user to
/// drop that sandbox must never be at its choosing.
#[test]
fn a_connector_s_own_code_cannot_select_any_of_the_host_s_hints() {
    let hosts = HINTS.iter().map(|(code, _)| *code);
    for code in hosts.chain(["document_unreadable"]) {
        let mut named = report(Origin::Destination, ErrorKind::Config, None);
        named.connector_code = Some(code.to_owned());
        assert_eq!(hint(&named, true), None, "a connector chose {code}");
    }
}

#[test]
fn a_connector_s_own_code_finds_its_hint_and_allows_the_path_may_be_wrong() {
    let mut named = report(Origin::Destination, ErrorKind::Config, None);
    named.connector_code = Some("database_not_found".to_owned());
    let said = hint(&named, false).expect("a hint for the database's failure to open");
    assert!(said.starts_with("the path may be wrong"), "{said}");
    named.connector_code = Some("any_other".to_owned());
    assert_eq!(hint(&named, false), None);
}
