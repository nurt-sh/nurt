//! `cargo xtask lint`'s check that each ADR states its decision in force: a record whose
//! decision changed is rewritten, never annotated with what changed it nor tagged with the step
//! of the work that brought it, and no two records share a number.
//!
//! The records are the Markdown files of every directory named `adr` beneath `docs`, as
//! `docs/adr` and a connector's `docs/connectors/<name>/adr`, found by walking `docs`.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;

use anyhow::Context as _;
use regex::Regex;
use walkdir::WalkDir;

use crate::rules::{Finding, Rule};

/// The directory beneath which the decision records are, relative to the repository root.
const DOCS: &str = "docs";

/// The name of each directory of decision records.
const RECORDS: &str = "adr";

/// Words that annotate a record with a change rather than state its decision: an amendment or
/// supersession, a line-leading note of what a newer record does, and "since" a record.
static NARRATED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?im)\bamend(?:s|ed|ing|ments?)?\b",
        r"|\bsupersed(?:es|ed)\s+(?:by\s+)?ADR\b|\(superseded\b",
        r"|^[ \t]*\(ADR \d{4} (?:replaces|adds|has|bounds|charges|keeps)\b",
        r"|\bsince ADR \d{4}\b|\bADR \d{4} \w+ since\b",
    ))
    .expect("the pattern is a valid regular expression")
});

/// Tags that name a step of the work rather than its decision, and a numbered section of a
/// document outside the records, as `§12.5`.
///
/// A step's tag has a letter after its number, as `M4c`, `H1b` or `M5d2`; a bare one, as `M4`,
/// counts only beside what marks a step: "M4 is split", "M5's exit", "milestone M7", "(M9)". A
/// letter and a number alone name other things, as the H2 database or an Apple M1.
static SEQUENCED: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"(?m)\b[MH][0-9]+[a-z][0-9]*\b",
        r"|\bM[0-9]+(?:'s)?\s+(?:is\s+|was\s+)?(?i:split|exits?|milestones?|steps?)\b",
        r"|(?i:\b(?:milestones?|steps?|split)\s+)M[0-9]+\b|\(M[0-9]+\)",
        r"|§\s*[0-9]",
    ))
    .expect("the pattern is a valid regular expression")
});

/// Every finding in the records under `root`, with paths relative to `root`: each record's in
/// order, then each record whose number a record before it has.
pub(crate) fn check(root: &Path) -> anyhow::Result<Vec<(PathBuf, Finding)>> {
    let paths = records(root)?;
    let mut findings = Vec::new();
    for relative in &paths {
        let path = root.join(relative);
        let text =
            fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))?;
        let text = text.as_str();
        let mut found: Vec<(usize, Finding)> = [
            (&*NARRATED, "narrates a change"),
            (&*SEQUENCED, "names a step of the work or a spec's section"),
        ]
        .into_iter()
        .flat_map(|(pattern, what)| {
            pattern
                .find_iter(text)
                .map(move |matched| (matched.start(), finding(text, &matched, what)))
        })
        .collect();
        found.sort_by_key(|(start, _)| *start);
        findings.extend(
            found
                .into_iter()
                .map(|(_, finding)| (relative.clone(), finding)),
        );
    }
    findings.extend(numbered_twice(&paths));
    Ok(findings)
}

/// The paths of the records under `root`, relative to it and in order: the Markdown files in
/// each directory named [`RECORDS`] beneath [`DOCS`], wherever the walk finds one.
fn records(root: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let docs = root.join(DOCS);
    if !docs.exists() {
        return Ok(Vec::new());
    }
    let mut paths = Vec::new();
    for entry in WalkDir::new(&docs) {
        let entry = entry.with_context(|| format!("walking {}", docs.display()))?;
        let path = entry.path();
        let filed = path
            .parent()
            .is_some_and(|dir| dir.file_name() == Some(OsStr::new(RECORDS)));
        if filed && !entry.file_type().is_dir() && path.extension().is_some_and(|ext| ext == "md") {
            paths.push(path.strip_prefix(root).unwrap_or(path).to_path_buf());
        }
    }
    paths.sort();
    Ok(paths)
}

/// A finding at each of `paths` whose number a path before it has, naming that path.
fn numbered_twice(paths: &[PathBuf]) -> Vec<(PathBuf, Finding)> {
    let mut first: BTreeMap<u64, &Path> = BTreeMap::new();
    let mut findings = Vec::new();
    for path in paths {
        let Some(number) = number(path) else {
            continue;
        };
        match first.entry(number) {
            Entry::Vacant(vacant) => {
                vacant.insert(path);
            }
            Entry::Occupied(taken) => findings.push((
                path.clone(),
                Finding {
                    line: 1,
                    rule: Rule::RecordNumber,
                    message: format!(
                        "ADR {number:04} is {}'s number too: give each record a number of its own",
                        taken.get().display()
                    ),
                },
            )),
        }
    }
    findings
}

/// The number a record's file name begins with, as 16 of `0016-serving-and-hosting.md`.
fn number(path: &Path) -> Option<u64> {
    let name = path.file_name()?.to_str()?;
    let digits = name
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(name.len());
    name[..digits].parse().ok()
}

/// The finding at `matched` in `text`, of which `what` says what is wrong.
fn finding(text: &str, matched: &regex::Match<'_>, what: &str) -> Finding {
    let line = text[..matched.start()].matches('\n').count() + 1;
    let words = matched
        .as_str()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    Finding {
        line,
        rule: Rule::RecordHistory,
        message: format!("`{words}` {what}: state the decision in force instead"),
    }
}
