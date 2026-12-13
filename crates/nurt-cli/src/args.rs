//! The command line's words: the verbs, the host's policy in the operator's words, and output.

#[cfg(test)]
mod tests;

use std::ffi::OsString;
use std::io;
use std::path::PathBuf;

use clap::builder::styling::{AnsiColor, Effects, Style, Styles};
use clap::builder::{OsStringValueParser, TypedValueParser};
use clap::{Args, Parser, Subcommand, ValueEnum};

/// The look of `--help` and of a usage error, in the palette of the rest of the command line.
const STYLES: Styles = Styles::styled()
    .header(Style::new().effects(Effects::BOLD))
    .usage(Style::new().effects(Effects::BOLD))
    .literal(AnsiColor::Cyan.on_default())
    .placeholder(Style::new().effects(Effects::DIMMED))
    .valid(AnsiColor::Green.on_default())
    .invalid(AnsiColor::Yellow.on_default())
    .error(AnsiColor::Red.on_default());

const EXAMPLES: &str = "  nurt init                  Writes a starter document, nurt.yaml
  nurt check nurt.yaml       Builds the pipeline it describes, moving no data
  nurt run nurt.yaml         Loads it
  nurt certify ./connector   Certifies a connector against the protocol's clauses
";

const EXAMPLES_INIT: &str = "  nurt init
  nurt init pipelines/orders.yaml
";

const EXAMPLES_CHECK: &str = "  nurt check nurt.yaml
  nurt check nurt.yaml --trust-binaries
";

const EXAMPLES_RUN: &str = "  nurt run nurt.yaml
  nurt run nurt.yaml --events events.ndjson --report report.json
";

const EXAMPLES_CERTIFY: &str = "  nurt certify ./target/release/nurt-connector-tickets
  nurt certify ./connector --role source --trust-binaries
";

/// `lines` under an `Examples:` heading in the look of the help's other headings.
fn examples(lines: &str) -> String {
    let heading = Style::new().effects(Effects::BOLD);
    format!("{heading}Examples:{heading:#}\n{lines}")
}

/// `path` from the root: a relative one is taken from the working directory, as any command takes
/// it, so whatever reads it later reads the path the shell that typed it meant. Its `.` steps name
/// nothing and are dropped; a `..` is kept, as the links before it decide where it leads.
pub(crate) fn from_here(path: OsString) -> io::Result<PathBuf> {
    std::path::absolute(path)
}

/// `path` as [`from_here`] takes it, but `-`, which names a standard stream.
fn from_here_unless_standard(path: OsString) -> io::Result<PathBuf> {
    if path == "-" {
        return Ok(PathBuf::from(path));
    }
    from_here(path)
}

/// `path` as [`from_here`] takes it, but a program named alone, which is looked up on `PATH`
/// where it runs.
fn program_from_here(path: OsString) -> io::Result<PathBuf> {
    let path = PathBuf::from(path);
    if path.components().count() > 1 {
        from_here(path.into_os_string())
    } else {
        Ok(path)
    }
}

/// A path the command line takes, as [`from_here`] takes it.
fn path() -> impl TypedValueParser<Value = PathBuf> {
    OsStringValueParser::new().try_map(from_here)
}

/// A path the command line takes, or `-` for a standard stream, as [`from_here_unless_standard`]
/// takes it.
pub(crate) fn path_or_standard() -> impl TypedValueParser<Value = PathBuf> {
    OsStringValueParser::new().try_map(from_here_unless_standard)
}

/// A program the command line takes, as [`program_from_here`] takes it.
fn program() -> impl TypedValueParser<Value = PathBuf> {
    OsStringValueParser::new().try_map(program_from_here)
}

/// Write, check, run, inspect and certify nurt pipelines and connectors.
#[derive(Debug, Parser)]
#[command(name = "nurt", version, styles = STYLES, after_help = examples(EXAMPLES))]
pub(crate) struct Cli {
    #[command(subcommand)]
    pub(crate) verb: Verb,
    #[command(flatten)]
    pub(crate) host: HostArgs,
    /// How results print: plain on a terminal and JSON elsewhere, or as named.
    #[arg(long, value_enum, default_value_t = Output::Auto, global = true)]
    pub(crate) output: Output,
    /// The least level logged to standard error; `RUST_LOG`, where set, wins.
    #[arg(
        long,
        value_name = "LEVEL",
        default_value = "warn",
        value_parser = ["off", "error", "warn", "info", "debug", "trace"],
        global = true
    )]
    pub(crate) log_level: String,
    /// When output is coloured: where it is written to a terminal, always, or never.
    #[arg(long, value_enum, value_name = "WHEN", default_value_t = Color::Auto, global = true)]
    pub(crate) color: Color,
    /// Prints only results and failures: no progress, notes or event lines.
    #[arg(short, long, global = true)]
    pub(crate) quiet: bool,
}

/// The host's policy: the operator's file, then these flags over it, a flag given standing in
/// place of what the file says for that setting.
#[derive(Clone, Debug, Default, Args)]
pub(crate) struct HostArgs {
    /// The operator's host file; by default
    /// `$XDG_CONFIG_HOME/nurt/host.yaml`, where it exists.
    #[arg(long = "host", value_name = "PATH", global = true, value_parser = path())]
    pub(crate) file: Option<PathBuf>,
    /// A directory local connectors are found in; by default
    /// `$XDG_DATA_HOME/nurt/connectors`.
    #[arg(long, value_name = "DIR", global = true, value_parser = path())]
    pub(crate) connectors: Vec<PathBuf>,
    /// Runs local connectors with your own access, in no sandbox.
    #[arg(long, global = true)]
    pub(crate) trust_binaries: bool,
    /// A root a document may let its connectors write beneath; `nurt certify` grants each root to
    /// its connector, so give it roots side by side, none beneath another.
    #[arg(long, value_name = "PATH", global = true, value_parser = path())]
    pub(crate) allow_write: Vec<PathBuf>,
    /// A root a document may let its connectors read beneath; `nurt certify` grants each root to
    /// its connector, so give it roots side by side, none beneath another.
    #[arg(long, value_name = "PATH", global = true, value_parser = path())]
    pub(crate) allow_read: Vec<PathBuf>,
    /// Lets a document let its sandboxed connectors share this host's network, its loopback
    /// services included; `nurt certify` grants it to its connector.
    #[arg(long, global = true)]
    pub(crate) allow_network: bool,
    /// An environment variable a configuration's `${env:NAME}` may reach.
    #[arg(long, value_name = "NAME", global = true)]
    pub(crate) allow_env: Vec<String>,
    /// A private directory a configuration's `${file:/path}` may reach beneath, which the host
    /// reads, never a connector.
    #[arg(long, value_name = "DIR", global = true, value_parser = path())]
    pub(crate) allow_secret_files: Vec<PathBuf>,
    /// The host's certificate chain, in PEM, for remote connectors.
    #[arg(
        long,
        value_name = "PATH",
        global = true,
        requires_all = ["tls_key", "tls_ca"],
        value_parser = path()
    )]
    pub(crate) tls_cert: Option<PathBuf>,
    /// The host's private key, in PEM.
    #[arg(long, value_name = "PATH", global = true, requires = "tls_cert", value_parser = path())]
    pub(crate) tls_key: Option<PathBuf>,
    /// The CA bundle remote connectors' certificates chain to, in PEM.
    #[arg(long, value_name = "PATH", global = true, requires = "tls_cert", value_parser = path())]
    pub(crate) tls_ca: Option<PathBuf>,
}

/// How results print.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Output {
    Auto,
    Plain,
    Json,
}

/// When output is coloured.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Color {
    Auto,
    Always,
    Never,
}

#[derive(Debug, Subcommand)]
pub(crate) enum Verb {
    /// Writes a starter document.
    #[command(after_help = examples(EXAMPLES_INIT))]
    Init {
        /// Where the document is written; it must not exist.
        #[arg(default_value = "nurt.yaml", value_parser = path())]
        path: PathBuf,
    },
    /// Builds the pipeline a document describes: validates it, places and handshakes its
    /// connectors, checks its streams, modes and transforms; no data moves.
    #[command(after_help = examples(EXAMPLES_CHECK))]
    Check {
        /// The pipeline's document.
        #[arg(value_parser = path())]
        document: PathBuf,
    },
    /// Prints the source's catalog.
    Discover {
        /// The pipeline's document.
        #[arg(value_parser = path())]
        document: PathBuf,
    },
    /// Runs the pipeline a document describes; the first SIGINT or SIGTERM stops it after its
    /// next commit, a second at once.
    #[command(after_help = examples(EXAMPLES_RUN))]
    Run {
        /// The pipeline's document.
        #[arg(value_parser = path())]
        document: PathBuf,
        /// Writes each event as a line of JSON to PATH, or to standard output for `-`.
        #[arg(long, value_name = "PATH|-", value_parser = path_or_standard())]
        events: Option<PathBuf>,
        /// Writes the run's report, as JSON, to PATH.
        #[arg(long, value_name = "PATH", value_parser = path())]
        report: Option<PathBuf>,
    },
    /// Resets what a pipeline committed; it opens a session, which fences a run of the pipeline
    /// in progress, as any write does.
    State {
        #[command(subcommand)]
        action: StateAction,
    },
    /// Prints the document's JSON Schema, or a connector's configuration schema.
    Schema {
        /// The document's schema.
        #[arg(long, conflicts_with = "connector")]
        document: bool,
        /// A connector's id, placed as a pipeline would place it.
        #[arg(required_unless_present = "document")]
        connector: Option<String>,
        /// The role the connector is asked for.
        #[arg(long, value_enum, default_value_t = Side::Source)]
        role: Side,
    },
    /// Lists what the host can place and what this machine can run of it.
    ///
    /// Each connector binary in the connector directories, marked where the host would refuse
    /// it, with why: a name no connector id ends in, or a binary or a directory on the way to it
    /// that another user may change. Then how local connectors run: trusted, or in the sandbox,
    /// and then whether this machine can make the sandbox, which bubblewrap is run to answer;
    /// and whether remote connectors are reached.
    Connectors,
    /// Certifies a connector, from its binary or at its endpoint, against the protocol's clauses.
    #[command(after_help = examples(EXAMPLES_CERTIFY))]
    Certify(crate::certify::CertifyArgs),
    /// Makes connector projects, and installs connectors.
    Connector {
        #[command(subcommand)]
        action: ConnectorAction,
    },
    /// Prints shell completions.
    Completions {
        /// The shell.
        shell: clap_complete::Shell,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum StateAction {
    /// Resets streams: their positions, or with --tables their tables too; or with --all a whole
    /// pipeline whose state no run reads.
    ///
    /// Only the destination is placed: which streams the pipeline recorded, and whether each one's
    /// source can read it again, are in the pipeline's state there, so a pipeline resets whether
    /// or not its source connector is installed and its source answers.
    Reset {
        /// The pipeline's document.
        #[arg(value_parser = path())]
        document: PathBuf,
        /// The streams reset, each as the pipeline's state shows it: its namespace, a dot and its
        /// name, or its name alone; or by its identity, with --namespace or --no-namespace.
        #[arg(required_unless_present = "all")]
        streams: Vec<String>,
        /// Names each stream given by its identity, a name in this namespace: for one of two
        /// recorded streams that show alike, as `a.b` + `c` beside `a` + `b.c`.
        #[arg(long, value_name = "NAMESPACE", conflicts_with_all = ["no_namespace", "all"])]
        namespace: Option<String>,
        /// Names each stream given by its identity, a name in no namespace.
        #[arg(long, conflicts_with = "all")]
        no_namespace: bool,
        /// Drops the streams' tables too.
        #[arg(long)]
        tables: bool,
        /// Resets the whole pipeline whose state no run reads: deletes every record of it and drops
        /// every table the destination names as the pipeline's; it needs --tables, and state a run
        /// reads is refused once the pipeline's older sessions are fenced, so a run in progress
        /// ends.
        #[arg(long, conflicts_with = "streams", requires = "tables")]
        all: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Side {
    Source,
    Destination,
}

#[derive(Debug, Subcommand)]
pub(crate) enum ConnectorAction {
    /// Writes a connector project whose certify test passes on its first run.
    New {
        /// The connector's name: its id is io.example.<name>.
        name: String,
        /// The project's language.
        #[arg(long, value_enum, default_value_t = Lang::Rust)]
        lang: Lang,
        /// The directory the project's directory is made in.
        #[arg(long, value_name = "DIR", default_value = ".", value_parser = path())]
        into: PathBuf,
    },
    /// Installs a connector in the first connector directory: a native binary, or a Python
    /// connector's wheel as a directory connector, an environment of its own.
    ///
    /// A file whose name ends in `.whl` is a wheel, and any other a native binary, which is not
    /// run: it is placed by its name, `nurt-connector-<name>`, by which the host finds the
    /// connector whose id's last segment is `<name>`, and a binary that serves another id is
    /// refused at its handshake as the host places it, which names both. The connector directory,
    /// and each directory made on the way to it, is made mode 0700, and nothing is installed
    /// where a directory on the way is one the host refuses every connector beneath, as one
    /// another user may write: the refusal names it and how to mend it. The binary is copied to a
    /// file of its own beside its place, mode 0700, and renamed over what is there in one step: a
    /// pipeline that starts it starts the old binary or the new one, whole, and one running it
    /// goes on with the binary it started, but where it starts it again in the sandbox it fails as
    /// `binary_replaced`, and is run again. The install says where the binary lies and its
    /// SHA-256, which a document's `digest` takes.
    ///
    /// A wheel's environment is made with Python 3.11 or later, and holds the connector's
    /// packages and its launcher, `bin/nurt-connector`; none of the connector's code runs while
    /// it is installed, since pip runs from an environment of its own, reads none of its
    /// configuration and installs wheels alone, refusing a wheel that needs a package by a URL.
    /// Installing a connector again replaces its tree, in one step, and only a tree an install of
    /// that connector made: a pipeline running it then fails, its files gone with the tree
    /// replaced, and is run again once the install is done. The tree holds no pip, and anything
    /// run from it by hand, its interpreter included, runs the connector's code with your access,
    /// outside any sandbox: its packages are read as files,
    /// `lib/python3.N/site-packages/*.dist-info`. The install records the connector's id in the
    /// tree as `nurt-connector.id`.
    ///
    /// While it runs, an install holds `.nurt-install.lock` in the connector directory, a file of
    /// its own. Where the host runs local connectors in the sandbox and this machine cannot make
    /// it, the install says why, as `nurt connectors` does, before a run fails for it.
    Install(InstallArgs),
}

/// What `connector install` installs, and with what.
#[derive(Debug, Args)]
pub(crate) struct InstallArgs {
    /// The connector: a native binary, `nurt-connector-<name>`, or a wheel, by its `.whl` name,
    /// naming one `nurt.connectors` entry point: its connector's id and what its launcher serves,
    /// a class, or a tuple of a source class and a destination class.
    #[arg(value_name = "PATH", value_parser = path())]
    pub(crate) path: PathBuf,
    /// The interpreter a wheel's environment is made with, by default `python3` on the path; on
    /// Linux one in the system's directories, which the sandbox shows.
    #[arg(long, value_name = "PATH", value_parser = program())]
    pub(crate) python: Option<PathBuf>,
    /// A requirements file holding, each with its hash, every package a wheel needs: only those
    /// are installed.
    ///
    /// Each line names a wheel, `name==version` with its `--hash`, or where wheels are found,
    /// `--index-url`, `--extra-index-url`, `--find-links` or `--no-index`, since pip reads none of
    /// its own configuration: a wheel at a URL is named by `--find-links` and its version. Any
    /// other line is refused, and no `${...}` is expanded: an index's credentials come from
    /// `.netrc`.
    #[arg(long, value_name = "FILE", value_parser = path())]
    pub(crate) requirements: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(crate) enum Lang {
    Rust,
    Python,
}
