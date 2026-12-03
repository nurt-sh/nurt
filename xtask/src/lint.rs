//! `cargo xtask lint`: runs the rules over every Rust file in the repository, and checks where
//! `unsafe` code may be and which crates must unwind.

#[cfg(test)]
mod tests;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use anyhow::Context as _;
use walkdir::WalkDir;

use crate::codegen::{FORMS, GENERATED};
use crate::lexer::scan;
use crate::rules::{self, FileRole, Finding, Severity};
use crate::unsafe_code;
use crate::unwinding::Unwinding;

/// Build output, never scanned, relative to the repository root.
const BUILD_OUTPUT: &[&str] = &["examples/rust/target", "fuzz/target"];

/// Directories scanned for Rust sources, relative to the repository root.
const SOURCE_ROOTS: &[&str] = &["crates", "examples", "fuzz", "xtask"];

/// Every finding in the tree under `root`, with paths relative to `root`.
///
/// `own` says the tree is this repository's, which alone holds the audited crate and the
/// generated protocol code. That code, the messages and their forms, is held to no comment or
/// style rule, and to every rule about `unsafe` code.
pub(crate) fn lint_tree(root: &Path, own: bool) -> anyhow::Result<Vec<(PathBuf, Finding)>> {
    let mut all = Vec::new();
    let mut unwinding = Unwinding::default();
    for dir in SOURCE_ROOTS
        .iter()
        .map(|dir| root.join(dir))
        .filter(|dir| dir.exists())
    {
        let walk = WalkDir::new(&dir).sort_by_file_name().into_iter();
        let built = |path: &Path| BUILD_OUTPUT.iter().any(|output| path == root.join(output));
        for entry in walk.filter_entry(|entry| !built(entry.path())) {
            let entry = entry.with_context(|| format!("walking {}", dir.display()))?;
            let path = entry.path();
            if path.extension().is_none_or(|ext| ext != "rs") {
                continue;
            }
            let source =
                fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
            let relative = path.strip_prefix(root).unwrap_or(path).to_path_buf();
            let mut findings = Vec::new();
            if !own
                || ![GENERATED, FORMS]
                    .iter()
                    .any(|file| relative == Path::new(file))
            {
                let (role, scanned) = (FileRole::of(&relative), scan(&source));
                unwinding.read(&relative, role, &scanned, &source);
                findings = rules::check(role, &scanned);
            }
            findings.extend(unsafe_code::check_file(&relative, &source, own));
            all.extend(
                findings
                    .into_iter()
                    .map(|finding| (relative.clone(), finding)),
            );
        }
    }
    all.extend(unwinding.findings());
    all.sort_by(|(left, _), (right, _)| left.cmp(right));
    Ok(all)
}

/// The directory `lint` reads and whether it is this repository, whose root is `own_root`: the
/// `given` directory, canonicalized, or `own_root` itself when none is given.
pub(crate) fn target(given: Option<PathBuf>, own_root: &Path) -> anyhow::Result<(PathBuf, bool)> {
    let canonical = |dir: &Path| {
        dir.canonicalize()
            .with_context(|| format!("reading the root {}", dir.display()))
    };
    let own_root = canonical(own_root)?;
    match given {
        None => Ok((own_root, true)),
        Some(dir) => {
            let dir = canonical(&dir)?;
            let own = dir == own_root;
            Ok((dir, own))
        }
    }
}

/// Every finding in the repository at `root`, which is this one when `own` is set.
pub(crate) fn findings(root: &Path, own: bool) -> anyhow::Result<Vec<(PathBuf, Finding)>> {
    let mut findings = lint_tree(root, own)?;
    findings.extend(unsafe_code::check(root, own)?);
    findings.extend(crate::adr::check(root)?);
    Ok(findings)
}

/// Prints every finding under `root` and fails when any has error severity.
#[expect(clippy::print_stdout, reason = "findings are the command's output")]
pub(crate) fn run(root: &Path, own: bool) -> anyhow::Result<ExitCode> {
    let mut errors = 0;
    for (path, finding) in &findings(root, own)? {
        let level = match finding.rule.severity() {
            Severity::Error => {
                errors += 1;
                "error"
            }
            Severity::Warning => "warning",
        };
        let (line, rule, message) = (finding.line, finding.rule, &finding.message);
        println!("{}:{line}: {level}[{rule:?}]: {message}", path.display());
    }
    Ok(if errors == 0 {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
