//! `nurt connector install`: a native connector's binary placed by its name, or a connector's
//! wheel as a directory connector, one isolated, operator-owned environment with its launcher;
//! either made without running any of the connector's code, in a connector directory the host
//! would search.
//!
//! No interpreter the install starts imports from the tree it makes, and nothing pip installs is
//! built from its source. The wheel, taken only under a wheel's file name, is copied once and read
//! from its archive by the base interpreter, with no `site`, refused where it needs a package by a
//! URL, and named to pip by its copy's absolute `file:` URL; a requirements file is read in nurt's
//! own grammar, wheels by version alone, and written again for pip with no requirement pip would
//! read as a path; pip runs from an environment of its own beside the tree, takes wheels alone
//! from an index or a directory of links, and installs into the tree as its prefix; and the tree
//! is then read as data alone.

mod directory;
mod environment;
mod extension;
mod native;
mod requirements;
#[cfg(test)]
mod tests;
mod tree;
mod version;
mod wheel;

use std::io;
use std::path::PathBuf;

use nurt_host::Bubblewrap;

use crate::ui;
pub(crate) use native::place;

/// What to install, and where.
#[derive(Clone, Debug)]
pub(crate) struct Installation {
    /// The connector's wheel.
    pub(crate) wheel: PathBuf,
    /// The interpreter the environment is made with; `python3` on the path where none is named.
    pub(crate) python: Option<PathBuf>,
    /// A requirements file holding, each with its hash, every package the wheel needs.
    pub(crate) requirements: Option<PathBuf>,
    /// The connector directory the tree is installed in, made where it is not there.
    pub(crate) connectors: PathBuf,
}

/// What an install made.
#[derive(Debug)]
pub(crate) struct Installed {
    /// The tree, `nurt-connector-<the id's last segment>` in the connector directory.
    pub(crate) tree: PathBuf,
    /// Why what it made beside the tree, the tree it replaced among it, is left there, where its
    /// removal failed.
    pub(crate) left: Option<String>,
}

/// Why a connector was not installed.
#[derive(Debug, thiserror::Error)]
pub(crate) enum InstallError {
    #[error("{} is no wheel file: {why}", path.display())]
    Wheel { path: PathBuf, why: String },
    #[error("{} failed {asked}", python.display())]
    InterpreterFailed {
        python: PathBuf,
        asked: &'static str,
    },
    #[error("{} is Python {found}; a connector needs 3.11 or later", python.display())]
    InterpreterTooOld { python: PathBuf, found: String },
    #[error(
        "{} lies outside the system directories a sandbox shows ({}), so a host that sandboxes \
         its connectors could not start one installed with it: install it with a system Python, \
         `--python /usr/bin/python3.N` (3.11 or later), or serve it without installing it, from \
         an environment holding its wheel, with `python -I -c '{serving}' --listen ADDRESS` and \
         the TLS flags, the pipeline naming that endpoint, which runs the connector's code with \
         your access, outside any sandbox",
        path.display(),
        Bubblewrap::SYSTEM.join(", ")
    )]
    InterpreterUnreachable { path: PathBuf, serving: String },
    #[error(
        "replacing {} needs a file system that exchanges two names in one step, which this one \
         does not: remove {} and install again",
        tree.display(),
        tree.display()
    )]
    Unexchangeable {
        tree: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("{} could not make the connector's environment", python.display())]
    VenvFailed { python: PathBuf },
    #[error("{} line {line} is refused: {why}", path.display())]
    Requirements {
        path: PathBuf,
        line: usize,
        why: requirements::Refused,
    },
    #[error("pip could not install the wheel and the packages it needs")]
    PipFailed,
    #[error(
        "the wheel or a package it needs replaces {}, which is the environment's own",
        path.display()
    )]
    ReplacesEnvironment { path: PathBuf },
    #[error(
        "the wheel names {}; a connector's wheel names one",
        ui::counted(*found, "nurt.connectors entry point", "nurt.connectors entry points")
    )]
    EntryPoints { found: usize },
    #[error("the entry point {target:?} names no attribute of a module")]
    EntryPointTarget { target: String },
    #[error("the entry point {name:?} names no connector id")]
    ConnectorId {
        name: String,
        #[source]
        source: nurt_connector::IdError,
    },
    #[error(
        "the launcher's first line would be {}, more than the kernel reads",
        ui::counted(*length, "byte", "bytes")
    )]
    ShebangTooLong { length: usize },
    #[error(
        "the launcher's interpreter, {}, holds whitespace, where the kernel ends its first line's \
         program",
        path.display()
    )]
    ShebangWhitespace { path: PathBuf },
    #[error(
        "{} holds what is no install of {id}: it is left as it is, so install elsewhere or remove \
         it",
        path.display()
    )]
    NameTaken { path: PathBuf, id: String },
    #[error(
        "{} is a directory connector, which a binary does not replace: remove it, or install \
         into another directory with --connectors",
        path.display()
    )]
    TreeThere { path: PathBuf },
    #[error(
        "{} is not named as the host finds a connector's binary, nurt-connector-<name>, where \
         <name> is the last segment of the connector's id, of lower-case letters, digits, `_` and \
         `-`: name it so, or install a Python connector from its .whl",
        path.display()
    )]
    BinaryName { path: PathBuf },
    #[error(
        "{} is no file: a native connector is installed from its binary, and a Python one from \
         its .whl",
        path.display()
    )]
    NoFile { path: PathBuf },
    #[error(
        "{} belongs to user {owner} with mode {mode:o}, so another user may change it, and the host \
         refuses every connector beneath it: {}",
        path.display(),
        mended(path, *owner)
    )]
    Shared {
        path: PathBuf,
        owner: u32,
        mode: u32,
    },
    #[error("another install is installing into {}", connectors.display())]
    InstallRunning { connectors: PathBuf },
    #[error("{context}")]
    Io {
        context: String,
        #[source]
        source: io::Error,
    },
}

impl InstallError {
    /// The stable code of the refusal.
    pub(crate) fn code(&self) -> &'static str {
        match self {
            Self::Wheel { .. } => "wheel",
            Self::BinaryName { .. } => "binary_name",
            Self::NoFile { .. } => "binary",
            Self::Shared { .. } => "binary_shared",
            Self::TreeThere { .. } => "name_taken",
            Self::InterpreterFailed { .. } => "interpreter_failed",
            Self::InterpreterTooOld { .. } => "interpreter_too_old",
            Self::InterpreterUnreachable { .. } => "interpreter_unreachable",
            Self::VenvFailed { .. } => "venv_failed",
            Self::Requirements { .. } => "requirements",
            Self::PipFailed => "pip_failed",
            Self::ReplacesEnvironment { .. } => "replaces_environment",
            Self::EntryPoints { .. } | Self::EntryPointTarget { .. } => "entry_points",
            Self::ConnectorId { .. } => "connector_id",
            Self::ShebangTooLong { .. } => "shebang_too_long",
            Self::ShebangWhitespace { .. } => "shebang_whitespace",
            Self::NameTaken { .. } => "name_taken",
            Self::InstallRunning { .. } => "install_running",
            Self::Io { .. } | Self::Unexchangeable { .. } => "io",
        }
    }
}

/// How the user mends a directory at `path`, of user `owner`, that the host refuses: theirs, or
/// the superuser's, takes write away from group and others; another user's is left for one of
/// their own.
fn mended(path: &std::path::Path, owner: u32) -> String {
    let ours = rustix::process::geteuid().as_raw();
    if owner == ours || owner == 0 {
        format!(
            "`chmod go-w {}` takes write away from group and others",
            path.display()
        )
    } else {
        "install into a directory of your own with --connectors".to_owned()
    }
}

/// An error of `context`, from `source`.
fn io_error(context: impl Into<String>) -> impl FnOnce(io::Error) -> InstallError {
    let context = context.into();
    move |source| InstallError::Io { context, source }
}

/// What `work`, which touches the file system and may block, answers, done on a thread that may
/// block; a panic there is resumed here.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    tokio::task::spawn_blocking(work)
        .await
        .unwrap_or_else(|joined| std::panic::resume_unwind(joined.into_panic()))
}

/// Installs `installation`'s wheel as a directory connector, replacing an earlier install of the
/// same connector.
///
/// Only a copy of an existing wheel file reaches pip, named by its `file:` URL, which no index is
/// asked for; with requirements, read in nurt's grammar, `--require-hashes` covers every package,
/// the wheel among them.
///
/// Dropped before it ends, as it is when a signal ends the command line, it kills the processes
/// it started, every process of their groups, and removes what it was making; once its tree is
/// being put in place, the putting ends first.
///
/// # Errors
///
/// An [`InstallError`] naming the step that failed; the connector directory holds nothing new
/// then, but its lock file.
pub(crate) async fn install(installation: &Installation) -> Result<Installed, InstallError> {
    let held = wheel::held(&installation.wheel).await?;
    let requirements = match &installation.requirements {
        Some(path) => Some(requirements::read(path).await?),
        None => None,
    };
    let named = installation
        .python
        .clone()
        .unwrap_or_else(|| PathBuf::from("python3"));
    // A path is taken from here: the install's processes run in a directory of their own.
    let python = if named.components().count() > 1 {
        std::path::absolute(&named).map_err(io_error(format!("resolving {}", named.display())))?
    } else {
        named
    };
    let facts = environment::facts(&python).await?;
    let described = wheel::described(&python, &held.path(), &installation.wheel).await?;
    let reference = wheel::reference(&described.name, &held.path(), &installation.wheel)?;
    let requirements = match requirements {
        Some(mut lines) => {
            let sha256 = &described.sha256;
            lines.push(requirements::wheel_line(
                &reference,
                sha256,
                &installation.wheel,
            )?);
            Some(lines)
        }
        None => None,
    };
    let (name, target) = described.entry_point()?;
    let id = nurt::ConnectorId::parse(name).map_err(|source| InstallError::ConnectorId {
        name: name.to_owned(),
        source,
    })?;
    let (module, attribute) = tree::target(target)?;
    environment::reachable(&facts, module, attribute)?;
    let connectors = tree::made(&installation.connectors, &id).await?;
    let last = id.as_str().rsplit('.').next().unwrap_or(id.as_str());
    let at = connectors.join(format!("nurt-connector-{last}"));
    let launcher = tree::launcher(&at, module, attribute)?;
    let locked = tree::locked(&connectors).await?;
    tree::swept(&connectors).await;
    tree::replaceable(&at, id.as_str()).await?;
    let staging = tree::staging(&connectors, locked, &at).await?;
    let made = async {
        environment::made(&python, &staging).await?;
        environment::installed(&staging, &reference, requirements.as_deref()).await?;
        tree::finished(&staging.tree(), launcher, id.as_str()).await
    }
    .await;
    // The wheel's copy, and where the install failed all it made, are removed where that may
    // block; dropped with the install, they are removed at once.
    blocking(move || drop(held)).await;
    if let Err(error) = made {
        blocking(move || drop(staging)).await;
        return Err(error);
    }
    let left = tree::placed(staging, &at).await?;
    Ok(Installed { tree: at, left })
}
