//! `cargo xtask coverage-gate`: prints llvm-cov's line and branch coverage, and fails when either
//! is below its threshold, or when the report counts no line, or no branch where branches are
//! gated.

#[cfg(test)]
mod tests;

use std::fmt::Write as _;
use std::fs;
use std::path::Path;
use std::process::ExitCode;

use anyhow::Context as _;
use serde::Deserialize;

/// The metric a report must always count some of: one that counts no line measured no code.
const LINES: &str = "lines";

#[derive(Debug, Deserialize)]
struct Export {
    data: Vec<ExportData>,
}

#[derive(Debug, Deserialize)]
struct ExportData {
    totals: Totals,
}

#[derive(Debug, Deserialize)]
struct Totals {
    lines: Summary,
    branches: Summary,
}

#[derive(Clone, Copy, Debug, Deserialize)]
struct Summary {
    count: u64,
    covered: u64,
}

impl Summary {
    /// Percentage covered; a metric that counts nothing has nothing left uncovered, and the gate
    /// judges it by its count instead (see [`Measured::short`]).
    fn percent(self) -> f64 {
        if self.count == 0 {
            return 100.0;
        }
        #[expect(clippy::cast_precision_loss, reason = "counts are far below 2^52")]
        let percent = self.covered as f64 * 100.0 / self.count as f64;
        percent
    }
}

/// A metric's coverage, how many it counted and the percentage it must reach.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Measured {
    pub(crate) metric: &'static str,
    pub(crate) counted: u64,
    pub(crate) actual: f64,
    pub(crate) required: f64,
}

impl Measured {
    /// Whether the metric falls short of the gate: below the percentage it must reach, or
    /// counting nothing where it must count some, which lines always must, and branches where
    /// they are gated, at a percentage above 0.
    pub(crate) fn short(&self) -> bool {
        if self.counted == 0 {
            return self.metric == LINES || self.required > 0.0;
        }
        self.actual < self.required
    }
}

/// Each metric of an llvm-cov JSON export, lines and branches, with `min_lines` and
/// `min_branches`, the percentages each must reach.
pub(crate) fn measured(
    json: &str,
    min_lines: f64,
    min_branches: f64,
) -> anyhow::Result<Vec<Measured>> {
    let export: Export = serde_json::from_str(json).context("parsing the llvm-cov JSON export")?;
    let totals = &export
        .data
        .first()
        .context("the llvm-cov export has no data")?
        .totals;
    Ok([
        (LINES, totals.lines, min_lines),
        ("branches", totals.branches, min_branches),
    ]
    .into_iter()
    .map(|(metric, summary, required)| Measured {
        metric,
        counted: summary.count,
        actual: summary.percent(),
        required,
    })
    .collect())
}

/// What the gate prints of `measured`: every metric's total, whether it passes or not, and an
/// error line for each that falls short, naming what it counted where it counted nothing.
pub(crate) fn summary(measured: &[Measured]) -> String {
    let mut summary = String::new();
    for Measured {
        metric,
        counted,
        actual,
        required,
    } in measured
    {
        let written = if *counted == 0 {
            writeln!(
                summary,
                "{metric} coverage: none counted, at least {required:.2}%"
            )
        } else {
            writeln!(
                summary,
                "{metric} coverage {actual:.2}%, at least {required:.2}%"
            )
        };
        written.expect("writing to a string");
    }
    for short in measured.iter().filter(|measured| measured.short()) {
        let Measured {
            metric,
            counted,
            actual,
            required,
        } = short;
        let written = if *counted > 0 {
            writeln!(
                summary,
                "error: {metric} coverage {actual:.2}% is below {required:.2}%"
            )
        } else if *metric == LINES {
            writeln!(
                summary,
                "error: the report counts 0 lines, so it measured no code: a filter may have \
                 left out every file"
            )
        } else {
            writeln!(
                summary,
                "error: the report counts 0 {metric}, where at least {required:.2}% of them must \
                 be covered"
            )
        };
        written.expect("writing to a string");
    }
    summary
}

/// Reads the export at `path`, prints every metric's total and each shortfall, and fails when
/// there is one.
#[expect(clippy::print_stdout, reason = "the totals are the command's output")]
pub(crate) fn run(path: &Path, min_lines: f64, min_branches: f64) -> anyhow::Result<ExitCode> {
    let json = fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    let measured = measured(&json, min_lines, min_branches)?;
    print!("{}", summary(&measured));
    Ok(if measured.iter().any(Measured::short) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}
