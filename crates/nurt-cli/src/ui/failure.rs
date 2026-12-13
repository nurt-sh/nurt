//! How a failure reads on a terminal: what failed, why, each code under who gave it, the hint the
//! connector gave, and a hint of the command line's own where one really helps.

#[cfg(test)]
mod tests;

use nurt::{Code, ErrorKind, ErrorReport, Origin};

use super::{Tone, Ui, wrapped};
use crate::output::{Failure, shown};

/// The hints by the code the engine or the host gave a failure; a hint never recommends
/// weakening a default without saying what that costs.
const HINTS: [(&str, &str); 8] = [
    (
        "connector_not_found",
        "`nurt connectors` lists the binaries the host finds; a connector is an executable \
         named nurt-connector-<name> in a --connectors directory",
    ),
    (
        "cursor_missing",
        "keep reading it in full; where its source ends each read that is not full on a \
         checkpoint, `nurt state reset <document> <stream> --tables` drops the stream's tables \
         for the next run to load again from its beginning",
    ),
    (
        "grant_outside",
        "the sandbox can write only what you grant; pass --allow-write naming a root that holds \
         the path",
    ),
    (
        "sandbox_missing",
        "install bubblewrap (`bwrap`), or pass --trust-binaries, which runs connectors with \
         your own access",
    ),
    (
        "sandbox_unavailable",
        "user namespaces are unavailable here; --trust-binaries runs connectors with your own \
         access, in no sandbox",
    ),
    (
        "sandbox_unsupported",
        "this platform has no sandbox; --trust-binaries runs connectors with your own access",
    ),
    (
        "state_invalid",
        "`nurt state reset <document> <stream> --tables` clears what state records of the \
         stream and drops the stream's tables, for the next run to load it again from its \
         beginning; where nurt cannot read the state at all, as state of another format, \
         `nurt state reset <document> --all --tables` deletes it and drops every table the \
         pipeline owns, for the next run to load every stream again",
    ),
    (
        "stream_ambiguous",
        "name the one meant by its identity: `nurt state reset <document> --namespace \
         <namespace> <name>`, or `--no-namespace <name>` for one in no namespace",
    ),
];

/// The hints by a connector's own code: a table of its own, as a connector is untrusted and
/// must not be able to choose any of the host's words, least of all one that drops its sandbox.
const CONNECTOR_HINTS: [(&str, &str); 1] = [(
    "database_not_found",
    "the path may be wrong; a sandboxed connector can also reach only what the document's \
     `access` grants and --allow-write allows",
)];

/// The text a terminal is shown for `failure`.
pub(crate) fn failure(failure: &Failure, ui: &Ui) -> String {
    match &failure.report {
        Some(report) => reported(report, failure.file_not_found, ui),
        None => block(&format!("{} {}", mark(ui), shown(&failure.message))),
    }
}

/// The text a terminal is shown for certification's failure `message`.
pub(crate) fn certify_failure(message: &str, ui: &Ui) -> String {
    block(&format!("{} {}", mark(ui), shown(message)))
}

fn reported(report: &ErrorReport, file_not_found: bool, ui: &Ui) -> String {
    let who = match report.origin {
        Origin::Source => "source failed: ",
        Origin::Destination => "destination failed: ",
        Origin::Engine => "",
    };
    let mut text = block(&format!("{} {who}{}", mark(ui), shown(&report.message)));
    let brush = ui.looks().err();
    for cause in &report.causes {
        if !report.message.contains(cause.as_str()) {
            text.push_str(&block(&format!(
                "  {} {}",
                brush.paint(Tone::Dim, "caused by:"),
                shown(cause)
            )));
        }
    }
    // Each code and a connector's hint under whose words they are: a connector's under its
    // side's name, never the host's `hint:`.
    for said in report.said() {
        let whose = format!("{}:", said.label);
        text.push_str(&block(&format!(
            "  {} {}",
            brush.paint(Tone::Dim, &whose),
            shown(said.text)
        )));
    }
    if let Some(hint) = hint(report, file_not_found) {
        text.push_str(&block(&format!(
            "  {} {hint}",
            brush.paint(Tone::Dim, "hint:")
        )));
    }
    text
}

/// The hint for what `report` says failed, if one really helps; `file_not_found` says that what
/// could not be read is not there.
fn hint(report: &ErrorReport, file_not_found: bool) -> Option<&'static str> {
    if report.kind == ErrorKind::Fenced {
        return Some(
            "a newer run or session of this pipeline opened: run this one again once it ends",
        );
    }
    let code = report.code.map(Code::as_str);
    if code == Some("document_unreadable") {
        return file_not_found.then_some("`nurt init` writes a starter document");
    }
    code.and_then(code_hint)
        .or_else(|| found(&CONNECTOR_HINTS, report.connector_code.as_deref()?))
}

/// The command line's hint for `code`, the engine's or the host's, where one really helps: what
/// a failure of that code is told.
pub(crate) fn code_hint(code: &str) -> Option<&'static str> {
    found(&HINTS, code)
}

/// The hint `table` holds for `code`.
fn found(table: &[(&str, &'static str)], code: &str) -> Option<&'static str> {
    let hint = table.iter().find(|(known, _)| *known == code);
    hint.map(|(_, hint)| *hint)
}

fn mark(ui: &Ui) -> String {
    ui.looks().err().paint(Tone::Bad, ui.looks().marks().fail)
}

/// `line`, wrapped to standard error's width, its later lines indented deeper than a label of
/// the layout's own, `caused by:`, `hint:` or one naming a code or a connector's hint, so no
/// text a connector chose wraps into one.
fn block(line: &str) -> String {
    let width = super::err_width().saturating_sub(1);
    let mut text = String::new();
    for wrapped in wrapped(line, width, "    ") {
        text.push_str(&wrapped);
        text.push('\n');
    }
    text
}
