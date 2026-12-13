//! What a verb's result looks like where standard output is a terminal, and off one.

#[cfg(test)]
mod tests;

use std::path::Path;
use std::time::Duration;

use indicatif::{HumanBytes, HumanCount};
use nurt::RunStatus;

use super::live::rate;
use super::{Tone, Ui, counted, fit, short_id, wrapped};
use crate::output::shown;

/// A local connector the host finds: its binary's file name, its path, and why the host would
/// not spawn it, where it would not.
pub(crate) struct LocalConnector {
    pub(crate) name: String,
    pub(crate) path: String,
    pub(crate) refused: Option<String>,
}

/// How the host runs local connectors, and whether this machine can make the sandbox it runs
/// them in.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Sandboxing {
    /// In the sandbox, which this machine makes.
    Sandboxed,
    /// In the sandbox, which this machine cannot make, as the sandbox said, with the command
    /// line's hint for that where it has one.
    Unmade {
        why: String,
        hint: Option<&'static str>,
    },
    /// Trusted, in no sandbox.
    Trusted,
}

impl Sandboxing {
    /// How local connectors run, in the words that follow `local connectors run`.
    pub(crate) fn words(&self) -> String {
        match self {
            Self::Sandboxed => "in the sandbox, which this machine makes".to_owned(),
            Self::Unmade { why, .. } => {
                let why = shown(why);
                format!("in the sandbox, which this machine cannot make: {why}")
            }
            Self::Trusted => "trusted, in no sandbox".to_owned(),
        }
    }
}

/// Whether the host reaches remote connectors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Remotes {
    Reached,
    NotReached,
}

/// One column of a table's rows, its cells already shown.
struct Column<'a> {
    header: &'a str,
    cells: Vec<String>,
}

/// A line of a result off a terminal: shown, and in `tone` where a colour asks for it.
pub(crate) fn plain_line(ui: &Ui, tone: Option<Tone>, line: &str) -> String {
    let line = shown(line);
    match tone {
        Some(tone) => ui.looks().out().paint(tone, line),
        None => line,
    }
}

/// `✓ orders  postgres → sqlite · 2 streams: a, b`.
pub(crate) fn check(checked: &nurt::Checked, ui: &Ui) -> String {
    let brush = ui.looks().out();
    let marks = ui.looks().marks();
    let names: Vec<String> = checked.streams.iter().map(shown).collect();
    let line = format!(
        "{} {}  {} {} {} {} {}: {}",
        brush.paint(Tone::Good, marks.ok),
        brush.paint(Tone::Name, shown(&checked.pipeline)),
        short_id(&checked.source.id),
        marks.arrow,
        short_id(&checked.destination.id),
        marks.dot,
        counted(checked.streams.len(), "stream", "streams"),
        names.join(", ")
    );
    wrapped_block(&[line])
}

/// The end of a run, on standard output.
pub(crate) fn run_summary(report: &nurt::Report, ui: &Ui) -> String {
    let brush = ui.looks().out();
    let marks = ui.looks().marks();
    let (tone, mark, word) = match report.status {
        RunStatus::Succeeded => (Tone::Good, marks.ok, "Succeeded"),
        RunStatus::Stopped => (Tone::Warn, marks.stop, "Stopped"),
        RunStatus::Cancelled => (Tone::Warn, marks.stop, "Cancelled"),
        RunStatus::Failed => (Tone::Bad, marks.fail, "Failed"),
        RunStatus::Running => (Tone::Warn, marks.skip, "Running"),
    };
    let mut lines = vec![format!(
        "{}  {}",
        brush.paint(tone, format!("{mark} {word}")),
        brush.paint(Tone::Name, shown(&report.pipeline)),
    )];
    // The streams' own bytes, the measure the table below shows, so the two add up.
    let bytes: u64 = report.streams.values().map(|stream| stream.bytes).sum();
    let mut totals = vec![
        counted(report.rows, "row", "rows"),
        HumanBytes(bytes).to_string(),
        counted(report.commits, "commit", "commits"),
        duration(report.elapsed),
    ];
    totals.extend(rate(report.rows, report.elapsed));
    lines.push(format!("  {}", totals.join(&format!(" {} ", marks.dot))));
    if matches!(report.status, RunStatus::Stopped | RunStatus::Cancelled) && !ui.quiet() {
        lines.push("  Run it again to continue from the last commit.".to_owned());
    }
    let mut text = wrapped_block(&lines);
    if !report.streams.is_empty() {
        text.push('\n');
        text.push_str(&streams_table(report, ui));
    }
    text
}

/// The table of what each stream committed.
fn streams_table(report: &nurt::Report, ui: &Ui) -> String {
    let streams = report.streams.values();
    let columns = [
        Column {
            header: "STREAM",
            cells: report.streams.keys().map(shown).collect(),
        },
        Column {
            header: "ROWS",
            cells: streams
                .clone()
                .map(|stream| HumanCount(stream.rows).to_string())
                .collect(),
        },
        Column {
            header: "BYTES",
            cells: streams
                .clone()
                .map(|stream| HumanBytes(stream.bytes).to_string())
                .collect(),
        },
        Column {
            header: "COMMITS",
            cells: streams
                .map(|stream| HumanCount(stream.commits).to_string())
                .collect(),
        },
    ];
    table(&columns, ui)
}

/// `discover`'s table of the catalog's streams.
pub(crate) fn catalog(catalog: &nurt::Catalog, ui: &Ui) -> String {
    let streams: Vec<_> = catalog.iter().collect();
    let columns = [
        Column {
            header: "STREAM",
            cells: streams.iter().map(|stream| shown(stream.name())).collect(),
        },
        Column {
            header: "READS",
            cells: streams
                .iter()
                .map(|stream| {
                    let modes: Vec<String> = stream
                        .read_modes()
                        .iter()
                        .map(|mode| format!("{mode:?}").to_lowercase())
                        .collect();
                    modes.join(", ")
                })
                .collect(),
        },
        Column {
            header: "KEY",
            cells: streams
                .iter()
                .map(|stream| match stream.primary_key() {
                    Some(key) => {
                        let columns: Vec<String> = key.iter().map(shown).collect();
                        columns.join(", ")
                    }
                    None => "-".to_owned(),
                })
                .collect(),
        },
        Column {
            header: "COLUMNS",
            cells: streams
                .iter()
                .map(|stream| match stream.schema() {
                    Some(schema) => schema.fields().len().to_string(),
                    None => "-".to_owned(),
                })
                .collect(),
        },
    ];
    table(&columns, ui)
}

/// `connectors`' table, each binary the host would refuse with why, then the sandbox and the
/// remote lines.
pub(crate) fn connectors(
    local: &[LocalConnector],
    sandboxing: &Sandboxing,
    remotes: Remotes,
    ui: &Ui,
) -> String {
    let columns = [
        Column {
            header: "CONNECTOR",
            cells: local.iter().map(|found| shown(&found.name)).collect(),
        },
        Column {
            header: "PATH",
            cells: local.iter().map(|found| shown(&found.path)).collect(),
        },
    ];
    let mut text = if local.is_empty() {
        "  No local connectors found.\n".to_owned()
    } else {
        table(&columns, ui)
    };
    let brush = ui.looks().out();
    let refused: Vec<String> = local
        .iter()
        .filter_map(|found| {
            let why = found.refused.as_ref()?;
            let mark = brush.paint(Tone::Bad, ui.looks().marks().fail);
            let name = shown(&found.name);
            Some(format!("  {mark} {name} is refused: {}", shown(why)))
        })
        .collect();
    if !refused.is_empty() {
        text.push('\n');
        text.push_str(&wrapped_block(&refused));
    }
    let remote = match remotes {
        Remotes::Reached => "are reached over mutual TLS",
        Remotes::NotReached => "are not reached",
    };
    let mut lines = vec![format!("  Local connectors run {}", sandboxing.words())];
    if let Sandboxing::Unmade {
        hint: Some(hint), ..
    } = sandboxing
    {
        lines.push(format!("  {} {hint}", brush.paint(Tone::Dim, "hint:")));
    }
    lines.push(format!("  Remote connectors {remote}"));
    text.push('\n');
    text.push_str(&wrapped_block(&lines));
    text
}

/// What a reset reset, and the epoch of its session.
pub(crate) fn reset(streams: &[String], dropped: &[String], epoch: u64, ui: &Ui) -> String {
    let brush = ui.looks().out();
    let head = format!(
        "{}  at epoch {epoch}",
        brush.paint(Tone::Good, format!("{} Reset", ui.looks().marks().ok)),
    );
    let mut text = wrapped_block(&[head]);
    let reset_rows = streams.iter().map(|stream| ("stream", stream));
    let dropped_rows = dropped.iter().map(|table| ("table", table));
    let rows: Vec<(&str, &String)> = reset_rows.chain(dropped_rows).collect();
    let columns = [
        Column {
            header: "RESET",
            cells: rows.iter().map(|(kind, _)| (*kind).to_owned()).collect(),
        },
        Column {
            header: "NAME",
            cells: rows.iter().map(|(_, name)| shown(name)).collect(),
        },
    ];
    text.push('\n');
    text.push_str(&table(&columns, ui));
    text
}

/// `✓ Created <path>`, then the commands to run next, unwrapped so that they can be copied.
pub(crate) fn created(path: &Path, next: &[String], ui: &Ui) -> String {
    let brush = ui.looks().out();
    let head = format!(
        "{} Created {}",
        brush.paint(Tone::Good, ui.looks().marks().ok),
        shown(path.display())
    );
    let mut text = wrapped_block(&[head]);
    if !ui.quiet() {
        for command in next {
            text.push_str("  Next: ");
            text.push_str(&shown(command));
            text.push('\n');
        }
    }
    text
}

/// `✓ Installed <path>`, then the binary's SHA-256 digest, unwrapped so that it can be copied.
pub(crate) fn installed(path: &Path, digest: &str, ui: &Ui) -> String {
    let brush = ui.looks().out();
    let head = format!(
        "{} Installed {}",
        brush.paint(Tone::Good, ui.looks().marks().ok),
        shown(path.display())
    );
    let mut text = wrapped_block(&[head]);
    text.push_str("  sha256 ");
    text.push_str(digest);
    text.push('\n');
    text
}

/// `span` as the command line prints every duration, each part rounded to the nearest:
/// under a minute in seconds to the tenth, a whole number without its tenth (`0.8s`, `2s`,
/// `59.9s`); from a minute in minutes and whole seconds (`1m 5s`); from an hour in hours,
/// minutes and whole seconds (`1h 2m 5s`).
///
/// A figure known more coarsely than to the tenth is brought to whole seconds before it is
/// printed: a clause's time, sampled each quarter-second, is cut to them, and a countdown is
/// rounded up to them, so it never shows a wait over that is not.
pub(crate) fn duration(span: Duration) -> String {
    let tenths = (span.as_millis() + 50) / 100;
    if tenths < 600 {
        let (seconds, tenth) = (tenths / 10, tenths % 10);
        return if tenth == 0 {
            format!("{seconds}s")
        } else {
            format!("{seconds}.{tenth}s")
        };
    }
    let seconds = (span.as_millis() + 500) / 1000;
    let (hours, minutes, seconds) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    if hours == 0 {
        format!("{minutes}m {seconds}s")
    } else {
        format!("{hours}h {minutes}m {seconds}s")
    }
}

/// `lines`, each wrapped to standard output's width, wrapped lines indented.
fn wrapped_block(lines: &[String]) -> String {
    let width = super::out_width().saturating_sub(1);
    let mut text = String::new();
    for line in lines {
        for wrapped in wrapped(line, width, "  ") {
            text.push_str(&wrapped);
            text.push('\n');
        }
    }
    text
}

/// A table of `columns`, its lines cut to standard output's width.
fn table(columns: &[Column<'_>], ui: &Ui) -> String {
    let brush = ui.looks().out();
    let marks = ui.looks().marks();
    let width = super::out_width();
    let widths: Vec<usize> = columns
        .iter()
        .map(|column| {
            let cells = column
                .cells
                .iter()
                .map(|cell| console::measure_text_width(cell));
            cells.fold(column.header.len(), usize::max) + 3
        })
        .collect();
    let rows = columns.first().map_or(0, |column| column.cells.len());
    let mut text = String::new();
    let line = |text: &mut String, cell: &dyn Fn(usize) -> String| {
        let mut line = String::from("  ");
        for (index, width) in widths.iter().enumerate() {
            let cell = cell(index);
            line.push_str(&console::pad_str(
                &cell,
                *width,
                console::Alignment::Left,
                None,
            ));
        }
        text.push_str(&fit(line.trim_end(), width, marks));
        text.push('\n');
    };
    line(&mut text, &|index| {
        brush.paint(Tone::Dim, columns[index].header)
    });
    for row in 0..rows {
        line(&mut text, &|index| {
            let cell = &columns[index].cells[row];
            if index == 0 {
                brush.paint(Tone::Name, cell)
            } else {
                cell.clone()
            }
        });
    }
    text
}
