//! `cargo xtask shipped`: checks that a connector binary built as a release builds it, its
//! package alone, carries none of certification's probes and no test connector.
//!
//! A build of the whole workspace turns `nurt-connector`'s `certify` feature on for every
//! package, through the certifier's own dependency on it. A release therefore builds a
//! connector's package by itself, and this check holds what that build resolves to. With
//! `--root`, it checks the packages another repository names, for the engine's surfaces and
//! those it adds.

#[cfg(test)]
mod tests;

use std::collections::BTreeSet;
use std::path::Path;
use std::process::{Command, ExitCode};
use std::str::FromStr;

use anyhow::Context as _;
use cargo_metadata::MetadataCommand;

/// The packages whose binaries a deployment runs, each with the binaries it ships.
const SHIPPED: &[(&str, &[&str])] = &[(
    "nurt-connector-reference",
    &["nurt-connector-files", "nurt-connector-sqlite"],
)];

/// The features that add a test or certification surface, by the package that has them.
const SURFACES: &[(&str, &[&str])] = &[
    ("nurt-connector", &["certify", "strategy", "testing"]),
    ("nurt-connector-reference", &["certify", "test-connectors"]),
    ("nurt-engine", &["bench", "failpoints", "sim"]),
    ("nurt-sql", &["bench"]),
];

/// A package and the names listed for it, written `package=name,name`: the binaries it ships, or
/// its features that add a test or certification surface.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Listed {
    pub(crate) package: String,
    pub(crate) names: Vec<String>,
}

impl FromStr for Listed {
    type Err = anyhow::Error;

    fn from_str(text: &str) -> anyhow::Result<Self> {
        let written = || format!("`{text}` is not written `package=name,name`");
        let (package, names) = text.split_once('=').with_context(written)?;
        let names: Vec<String> = names.split(',').map(str::to_owned).collect();
        let empty = package.is_empty() || names.iter().any(String::is_empty);
        anyhow::ensure!(!empty, written());
        Ok(Self {
            package: package.to_owned(),
            names,
        })
    }
}

impl Listed {
    /// Each row of `table`, a package and its names.
    fn from_table(table: &[(&str, &[&str])]) -> Vec<Self> {
        let listed = table.iter().map(|(package, names)| Self {
            package: (*package).to_owned(),
            names: names.iter().map(|name| (*name).to_owned()).collect(),
        });
        listed.collect()
    }
}

/// The packages to check and the binaries each ships: those `named`, or, where none is and the
/// repository is this one (`own`), this repository's own.
///
/// # Errors
///
/// Another repository that names no package: what it ships is its own to say.
pub(crate) fn shipping(own: bool, named: Vec<Listed>) -> anyhow::Result<Vec<Listed>> {
    if !named.is_empty() {
        return Ok(named);
    }
    anyhow::ensure!(
        own,
        "name each package another repository ships, with `--package package=binary,binary`"
    );
    Ok(Listed::from_table(SHIPPED))
}

/// The features that add a test or certification surface: the engine's, which every connector
/// builds on, and `added`.
pub(crate) fn with_engines(added: Vec<Listed>) -> Vec<Listed> {
    let mut surfaces = Listed::from_table(SURFACES);
    surfaces.extend(added);
    surfaces
}

/// A way a shipped build carries what it must not.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Violation {
    /// A build of `package` alone turns `feature` of `of` on.
    Surface {
        package: String,
        of: String,
        feature: String,
    },
    /// `package` builds `binary` without being asked, and it is not a binary it ships.
    Binary { package: String, binary: String },
    /// `package` no longer builds `binary`, which it ships, without being asked.
    Missing { package: String, binary: String },
}

/// The surfaces of `table` a build of `package` alone turns on, from `tree`: `cargo tree`'s
/// lines of `name version ...|features` for the build's packages.
pub(crate) fn surfaces(package: &str, tree: &str, table: &[Listed]) -> Vec<Violation> {
    let mut violations = BTreeSet::new();
    for line in tree.lines() {
        let Some((named, features)) = line.split_once('|') else {
            continue;
        };
        let name = named.split(' ').next().unwrap_or_default();
        let listed: Vec<&Listed> = table.iter().filter(|of| of.package == name).collect();
        for feature in features.split(',').map(str::trim) {
            if listed
                .iter()
                .any(|of| of.names.iter().any(|named| named == feature))
            {
                violations.insert((name.to_owned(), feature.to_owned()));
            }
        }
    }
    violations
        .into_iter()
        .map(|(of, feature)| Violation::Surface {
            package: package.to_owned(),
            of,
            feature,
        })
        .collect()
}

/// How the binaries `package` builds without being asked, `built`, differ from those it ships.
pub(crate) fn binaries(package: &str, ships: &[String], built: &[String]) -> Vec<Violation> {
    let extra = built
        .iter()
        .filter(|binary| !ships.contains(binary))
        .map(|binary| Violation::Binary {
            package: package.to_owned(),
            binary: binary.clone(),
        });
    let missing = ships
        .iter()
        .filter(|binary| !built.iter().any(|built| built == *binary))
        .map(|binary| Violation::Missing {
            package: package.to_owned(),
            binary: binary.clone(),
        });
    extra.chain(missing).collect()
}

/// Checks each of `shipping`, packages of the repository at `root`, for the surfaces of `table`,
/// and reports what its build alone carries that it must not.
pub(crate) fn run(root: &Path, shipping: &[Listed], table: &[Listed]) -> anyhow::Result<ExitCode> {
    let metadata = MetadataCommand::new()
        .current_dir(root)
        .no_deps()
        .other_options(vec!["--locked".to_owned()])
        .exec()
        .context("running cargo metadata")?;
    let mut violations = Vec::new();
    for Listed {
        package,
        names: ships,
    } in shipping
    {
        let tree = Command::new("cargo")
            .current_dir(root)
            .args(["tree", "--locked", "--edges", "normal", "--prefix", "none"])
            .args(["--format", "{p}|{f}", "--package", package])
            .output()
            .context("running cargo tree")?;
        anyhow::ensure!(tree.status.success(), "cargo tree failed for {package}");
        let tree = String::from_utf8_lossy(&tree.stdout);
        violations.extend(surfaces(package, &tree, table));
        let found = metadata
            .packages
            .iter()
            .find(|found| found.name.as_str() == package)
            .with_context(|| format!("no package {package}"))?;
        let built: Vec<String> = found
            .targets
            .iter()
            .filter(|target| target.is_bin() && target.required_features.is_empty())
            .map(|target| target.name.clone())
            .collect();
        violations.extend(binaries(package, ships, &built));
    }
    for violation in &violations {
        #[expect(clippy::print_stderr, reason = "the check reports to its user")]
        {
            eprintln!("{}", describe(violation));
        }
    }
    Ok(if violations.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

fn describe(violation: &Violation) -> String {
    match violation {
        Violation::Surface {
            package,
            of,
            feature,
        } => format!("a build of {package} alone turns on `{feature}` of {of}"),
        Violation::Binary { package, binary } => format!(
            "{package} builds `{binary}` without a feature, and does not ship it: give it \
             `required-features`, or list it as shipped"
        ),
        Violation::Missing { package, binary } => {
            format!("{package} ships `{binary}`, and no longer builds it without a feature")
        }
    }
}
