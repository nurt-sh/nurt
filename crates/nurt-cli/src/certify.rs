//! `nurt certify`: which connector, how to reach it and with what configuration, and how to
//! print what it met.

mod configured;
pub(crate) mod panics;
mod session;
#[cfg(test)]
mod tests;

use std::io::Write as _;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use clap::ValueEnum;
use clap::builder::TypedValueParser as _;
use nurt_certify::{
    CREDIT_WATCH, ClauseResult, DESTINATION_CLAUSES, Held, KILL_CLAUSES, Observed, Outcome,
    PROTOCOL_CLAUSES, Probe, RUN_TIMEOUT, Report, SOURCE_CLAUSES, SourceOptions, Target, Unprobed,
    Verdict, certify_destination_observed, certify_source_observed, json, markdown, plain,
    read_back,
};
use nurt_connector::ConnectorId;
use nurt_host::{
    Bubblewrap, ConnectorRef, Endpoint, Identity, Local, Redactions, Remote, StopsSpawned,
};
use session::{Session, ending, signalled};

use crate::Exit;
use crate::args::HostArgs;
use crate::output::{Mode, failure_json, written_within};
use crate::stopping::STOPPING;
use crate::ui::{self, Clause, Std, Ui};

/// Certifies a connector against the protocol's conformance clauses.
#[derive(Debug, clap::Args)]
pub(crate) struct CertifyArgs {
    /// The connector: its binary's path, a directory connector's, or the `grpcs://host:port`
    /// endpoint it listens at.
    #[arg(
        required_unless_present = "clauses",
        value_parser = clap::builder::StringValueParser::new().try_map(named)
    )]
    target: Option<String>,
    /// Certify this role alone; by default, every role the connector serves.
    #[arg(long, value_enum)]
    role: Option<Role>,
    /// A file holding the connector's configuration, as JSON, or `-` to read it from standard
    /// input; an empty object without it; a text value may refer to a secret as `${env:NAME}`
    /// or `${file:/absolute/path}`, where `--allow-env` and `--allow-secret-files` allow it, and no
    /// report then shows the secret.
    #[arg(long, value_name = "PATH", value_parser = crate::args::path_or_standard())]
    config_file: Option<PathBuf>,
    /// An environment variable passed to a spawned connector's own environment, which otherwise
    /// holds glibc's malloc tunables alone, and in a sandbox `TMPDIR` naming its scratch
    /// directory, whatever it was; unlike `--allow-env`, it gives the connector the variable.
    #[arg(long, value_name = "NAME")]
    pass_env: Vec<String>,
    /// Kills the connector at the points this seed draws, as a failed kill clause reports, to
    /// reproduce the failure.
    #[arg(long, value_name = "SEED")]
    kill_seed: Option<u64>,
    /// Gives each kill clause this many seconds for all its loads, rather than 300: a connector
    /// slower than about two seconds a commit needs more.
    #[arg(long, value_name = "SECONDS")]
    kill_timeout: Option<u64>,
    /// Watches a read whose credit is spent this many milliseconds after each grant, from 1 to
    /// 1000, rather than 1000: `P-CREDIT` then takes four times as long, and its pass notes the
    /// watch.
    #[arg(long, value_name = "MS", value_parser = clap::value_parser!(u64).range(1..))]
    credit_watch: Option<u64>,
    /// Ends the certification after this many seconds, rather than 3600 for each 64 MiB of
    /// `--clause-memory` where it may certify a source, failing every clause of a role still
    /// certifying then.
    #[arg(long, value_name = "SECONDS", conflicts_with = "no_timeout")]
    timeout: Option<u64>,
    /// Lets the certification take as long as its clauses' own bounds allow.
    #[arg(long)]
    no_timeout: bool,
    /// What exits 0: `complete`, every clause that applies seen to be met; `partial`, none
    /// failed and one passed, whatever was not observed.
    #[arg(long, value_enum, default_value_t = Require::Complete)]
    require: Require,
    /// Prints every clause, in Markdown, and exits.
    #[arg(long)]
    clauses: bool,
    /// Lets each source clause hold this many mebibytes of what the source sends at once,
    /// rather than 64, with every limit and time bound of the certification in proportion, the
    /// kill clause's among them: a source whose largest partition is more than about half of
    /// 64 MiB, a stream's rows render as more than about all of it, or the whole source, every
    /// stream together, is more than about one to 1.7 times it, as `S-RESUME` reads it up to six
    /// times, needs more, and certifying it holds up to about three times as much.
    // Listed beside `--credit-watch`; declared last, so the flags after that keep their places
    // among the host's.
    #[arg(
        long,
        value_name = "MIB",
        value_parser = clap::value_parser!(u64).range(1..),
        display_order = 6
    )]
    clause_memory: Option<u64>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Role {
    Source,
    Destination,
}

/// What a certification must show to exit 0: every clause that applies seen to be met, or none
/// failed and one passed, whatever was not observed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum Require {
    Complete,
    Partial,
}

/// Why the command ended without certifying.
enum Ended {
    /// It exits so, saying why.
    Failed(Exit, String),
    /// Standard output did not take what was written to it, as the message says: the failure is
    /// said on standard error alone, since a document after it would wait on what did not go,
    /// and could follow it.
    Unwritten(String),
}

impl Ended {
    /// How the command exits.
    fn exit(&self) -> Exit {
        match self {
            Self::Failed(exit, _) => *exit,
            Self::Unwritten(_) => Exit::Io,
        }
    }

    /// This end, its message followed by `more`.
    fn and(self, more: &impl std::fmt::Display) -> Self {
        match self {
            Self::Failed(exit, message) => Self::Failed(exit, format!("{message}; {more}")),
            Self::Unwritten(message) => Self::Unwritten(format!("{message}; {more}")),
        }
    }
}

/// Certifies the connector `args` names, as `host` lets it be reached, printing what it met as
/// `mode` says, and answers how the command exits.
pub(crate) fn certify(args: &CertifyArgs, host: &HostArgs, mode: Mode, ui: &Ui) -> Exit {
    let ran = if args.clauses {
        // Nothing listens for signals yet, so a stopped terminal's Ctrl-C ends this as it would
        // any program, and the document is not worth truncating.
        printed(write_stdout(&redactions().scrubbed(markdown()))).map(|()| Exit::Success)
    } else {
        run(args, host, mode, ui)
    };
    match ran {
        Ok(exit) => exit,
        Err(ended) => {
            let (exit, documented) = (ended.exit(), documented(&ended, mode));
            let (Ended::Failed(_, message) | Ended::Unwritten(message)) = ended;
            let message = redactions().scrubbed(message);
            if documented {
                print_json(&failure_json(exit, &message), ui).ok();
            } else if ui.rich_failures() {
                ui.last_words(ui::certify_failure(&message, ui));
            } else {
                ui.last_words(format!("nurt certify: {message}\n"));
            }
            exit
        }
    }
}

/// Whether a failure that `ended` the command is written as a JSON document, as `mode` asks: not
/// where standard output itself failed.
fn documented(ended: &Ended, mode: Mode) -> bool {
    mode == Mode::Json && matches!(ended, Ended::Failed(..))
}

/// The secrets the configuration's references resolved to: nothing this command prints holds
/// one.
pub(crate) fn redactions() -> &'static Redactions {
    static REDACTIONS: std::sync::OnceLock<Redactions> = std::sync::OnceLock::new();
    REDACTIONS.get_or_init(Redactions::new)
}

fn run(args: &CertifyArgs, host: &HostArgs, mode: Mode, ui: &Ui) -> Result<Exit, Ended> {
    if host.file.is_some() || !host.connectors.is_empty() {
        return Err(Ended::Failed(
            Exit::Usage,
            "--host and --connectors are for a pipeline's host: certify places the connector it \
             is named, with what --allow-read, --allow-write and --allow-network grant it"
                .to_owned(),
        ));
    }
    let watch = args.credit_watch.map(credit_watch).transpose()?;
    let memory = args.clause_memory.map(clause_memory).transpose()?;
    let config = configured::config(args, host)?;
    // Whatever the connector says, its output and its errors, is scrubbed before it is shown.
    let target = target(args, host)?.redactions(redactions().clone());
    let target = match args.kill_seed {
        Some(seed) => target.kill_seed(seed),
        None => target,
    };
    let target = match args.kill_timeout {
        Some(seconds) => target.kill_timeout(Duration::from_secs(seconds)),
        None => target,
    };
    let target = match watch {
        Some(watch) => target.credit_watch(watch),
        None => target,
    };
    let target = match memory {
        Some(bytes) => target.clause_memory(bytes),
        None => target,
    };
    // Held from before anything is spawned: however the certification ends, a panic of this
    // thread included, each connector it spawned is stopped with its whole process group.
    let stops = StopsSpawned::within(STOPPING);
    let mut session = Session::start(until(args)?)?;
    let certified = certified(args, mode, ui, &target, &config, &mut session);
    session.cleared(ui);
    let heard = certified.as_ref().err().and_then(signalled);
    let (stopped, heard) = session.stopped(stops, heard);
    let (roles, reports): (Vec<_>, Vec<_>) = ending(certified, stopped, heard)?.into_iter().unzip();
    let verdict = verdict(&reports);
    if mode == Mode::Json {
        let held: Vec<Held> = roles.iter().map(|role| target.held(*role)).collect();
        print_json(&json_document(&reports, &held, verdict), ui)?;
    }
    if !reports.iter().any(ran) {
        // Told on standard error: JSON's one value, the reports, is written and says it already.
        let message = "the connector serves none of the roles asked, so nothing was certified";
        ui.last_words(format!("nurt certify: {message}\n"));
        return Ok(Exit::Findings);
    }
    Ok(code(verdict, args.require, &reports))
}

/// The document `--json` prints of `reports` and their `verdict`, each naming what its
/// certification `held` the connector to as its role, each text a connector can have put in it
/// scrubbed of the configuration's secrets before JSON escapes it, which would make a form no
/// scrub knows.
fn json_document(reports: &[Report], held: &[Held], verdict: Verdict) -> String {
    let passed = verdict == Verdict::Passed;
    let reports = reports.iter().zip(held);
    let mut reports: Vec<_> = reports.map(|(report, held)| json(report, held)).collect();
    for report in &mut reports {
        scrub_texts(report);
    }
    let document = serde_json::json!({
        "verdict": verdict.as_str(),
        "passed": passed,
        "reports": reports,
    });
    format!("{document}\n")
}

/// Scrubs the texts of `report`, one report as JSON, that hold what a connector said: its
/// connector's name and version, and each clause's reason and note; its words for outcomes and
/// the clauses' own statements are left whole.
fn scrub_texts(report: &mut serde_json::Value) {
    let scrub = |field: Option<&mut serde_json::Value>| {
        if let Some(serde_json::Value::String(text)) = field {
            *text = redactions().scrubbed(std::mem::take(text));
        }
    };
    scrub(report.get_mut("connector"));
    scrub(report.get_mut("version"));
    if let Some(serde_json::Value::Array(clauses)) = report.get_mut("clauses") {
        for clause in clauses {
            scrub(clause.get_mut("reason"));
            scrub(clause.get_mut("note"));
        }
    }
}

/// When the certification's bound passes, when it has one: whoever asks for a bound gets one, so
/// a timeout the clock cannot hold is refused.
fn until(args: &CertifyArgs) -> Result<Option<Instant>, Ended> {
    let Some(bound) = bound(args.timeout, args.no_timeout, stretching(args)?) else {
        return Ok(None);
    };
    let until = Instant::now().checked_add(bound).ok_or_else(|| {
        let message = "--timeout is further ahead than the clock holds; see --no-timeout";
        Ended::Failed(Exit::Usage, message.to_owned())
    })?;
    Ok(Some(until))
}

/// What stretches the certification's bound: the clause memory `args` choose, where they may
/// certify a source's clauses.
fn stretching(args: &CertifyArgs) -> Result<SourceOptions, Ended> {
    let memory = args.clause_memory.map(clause_memory).transpose()?;
    Ok(match (memory, args.role) {
        (Some(bytes), None | Some(Role::Source)) => {
            SourceOptions::default().with_clause_memory(bytes)
        }
        _ => SourceOptions::default(),
    })
}

/// A watch of `millis` milliseconds, which is no longer than `P-CREDIT`'s own.
fn credit_watch(millis: u64) -> Result<Duration, Ended> {
    let watch = Duration::from_millis(millis);
    if watch > CREDIT_WATCH {
        let most = CREDIT_WATCH.as_millis();
        return Err(Ended::Failed(
            Exit::Usage,
            format!("--credit-watch is at most {most} ms"),
        ));
    }
    Ok(watch)
}

/// The bytes of `mebibytes`, which this machine addresses.
fn clause_memory(mebibytes: u64) -> Result<usize, Ended> {
    let bytes = usize::try_from(mebibytes)
        .ok()
        .and_then(|mib| mib.checked_mul(1 << 20));
    bytes.ok_or_else(|| {
        let most = usize::MAX >> 20;
        Ended::Failed(
            Exit::Usage,
            format!("--clause-memory is at most {most} MiB"),
        )
    })
}

/// The report of each role asked that the connector serves, or of every role when it serves
/// none, each printed as text as its certification ends.
fn certified(
    args: &CertifyArgs,
    mode: Mode,
    ui: &Ui,
    target: &Target,
    config: &serde_json::Value,
    session: &mut Session,
) -> Result<Vec<(nurt_connector::Role, Report)>, Ended> {
    let mut printed = Printed {
        mode,
        ui,
        target,
        held: Vec::new(),
    };
    let mut reports = Vec::new();
    if !matches!(args.role, Some(Role::Destination)) {
        let observed = Observed::new();
        let certifying = std::pin::pin!(certify_source_observed(target, config.clone(), &observed));
        let mut watch = Watch::new(ui, mode, nurt_connector::Role::Source);
        let report = session.ran_to(
            target,
            nurt_connector::Role::Source,
            &observed,
            certifying,
            &mut watch,
        )?;
        // No clause of a role the connector does not serve applies: unless the role was asked
        // for, or no role is served, its report is left out.
        if args.role.is_some() || ran(&report) {
            printed.report(&report, &mut watch)?;
            reports.push((nurt_connector::Role::Source, report));
        } else {
            printed.held.push(report);
        }
    }
    if !matches!(args.role, Some(Role::Source)) {
        let observed = Observed::new();
        let certifying = std::pin::pin!(async {
            // What the destination published is read back when it can be; else the clauses
            // that read it are not observed.
            let read_back = read_back(target, config).await;
            let probe: &dyn Probe = match &read_back {
                Some(read_back) => read_back,
                None => &Unprobed,
            };
            certify_destination_observed(target, config.clone(), probe, &observed).await
        });
        let role = nurt_connector::Role::Destination;
        let mut watch = Watch::new(ui, mode, role);
        let report = session.ran_to(target, role, &observed, certifying, &mut watch)?;
        let served = ran(&report);
        if served || reports.is_empty() {
            if !served {
                let source = nurt_connector::Role::Source;
                for held in std::mem::take(&mut printed.held) {
                    printed.report(&held, &mut Watch::new(ui, mode, source))?;
                    reports.push((source, held));
                }
            }
            printed.report(&report, &mut watch)?;
            reports.push((role, report));
        }
    }
    Ok(reports)
}

/// How long the certification may take: the `timeout` chosen, in seconds, else
/// [`RUN_TIMEOUT`] stretched as `options` stretch a source's clauses; no bound when `unbounded`.
///
/// `options` are [`stretching`]'s: a run that certifies a destination alone stretches nothing.
fn bound(timeout: Option<u64>, unbounded: bool, options: SourceOptions) -> Option<Duration> {
    if unbounded {
        return None;
    }
    let stretched = options.stretched(RUN_TIMEOUT);
    Some(timeout.map_or(stretched, Duration::from_secs))
}

/// The reports printed as text as each role ends, so a certification stopped from outside has
/// said what it found; as JSON they are one document, printed last.
struct Printed<'a> {
    mode: Mode,
    ui: &'a Ui,
    /// What was certified: a report names what it held the connector to.
    target: &'a Target,
    /// Reports of roles the connector does not serve, printed only when it serves none.
    held: Vec<Report>,
}

impl Printed<'_> {
    /// Prints `report` as this role's result: what is left of it after what `watch` showed.
    fn report(&self, report: &Report, watch: &mut Watch<'_>) -> Result<(), Ended> {
        let held = self.target.held(watch.role);
        match self.mode {
            Mode::Json => Ok(()),
            Mode::Plain if watch.live() => {
                watch.finish(report, &held);
                Ok(())
            }
            Mode::Plain if self.ui.rich_results() => {
                print(&whole_report(report, watch.role, &held, self.ui), self.ui)
            }
            Mode::Plain => print(&plain(report, &held), self.ui),
        }
    }
}

/// `report` in full, each line scrubbed as it is made, for a terminal nothing is animated on: its
/// verdict names what its certification `held` the connector to.
fn whole_report(report: &Report, role: nurt_connector::Role, held: &Held, ui: &Ui) -> String {
    let mut text = String::new();
    for result in &report.results {
        text.push_str(&ui::kept_line(result, None, ui));
        text.push('\n');
    }
    text.push_str(&ui::verdict_line(report, role, held, ui));
    text.push('\n');
    text
}

/// What is shown of a role under certification as its clauses finish.
///
/// Each clause's line goes through the painter, as it is found, so a certification stopped from
/// outside has already said what it found; the painter drops none of them, as `tick` retries
/// what it could not take.
struct Watch<'a> {
    ui: &'a Ui,
    live: bool,
    role: nurt_connector::Role,
    clauses: Vec<&'static Clause>,
    /// How many of the role's results have been shown.
    shown: usize,
    since: Instant,
}

impl<'a> Watch<'a> {
    fn new(ui: &'a Ui, mode: Mode, role: nurt_connector::Role) -> Self {
        let family = match role {
            nurt_connector::Role::Source => SOURCE_CLAUSES,
            nurt_connector::Role::Destination => DESTINATION_CLAUSES,
        };
        let kill = match role {
            nurt_connector::Role::Source => &KILL_CLAUSES[..1],
            nurt_connector::Role::Destination => &KILL_CLAUSES[1..],
        };
        let clauses = PROTOCOL_CLAUSES.iter().chain(family).chain(kill).collect();
        Self {
            ui,
            // Only where lines can be placed above the spinner, standard output being a terminal.
            live: mode == Mode::Plain && ui.rich_results() && ui.animating(),
            role,
            clauses,
            shown: 0,
            since: Instant::now(),
        }
    }

    /// Whether this role's clauses are printed as they finish.
    fn live(&self) -> bool {
        self.live
    }

    /// Shows what `observed` was told since the last call, and the clause under way.
    fn tick(&mut self, observed: &Observed) {
        if !self.ui.animating() {
            return;
        }
        let results = observed.results();
        // A role that applies to nothing is held back: its report may never be printed.
        if self.live && results.iter().any(applies) {
            for result in results.iter().skip(self.shown) {
                let took = self.took();
                let line = ui::kept_line(result, Some(took), self.ui);
                if !self.ui.above(Std::Out, &line) {
                    break;
                }
                self.shown += 1;
            }
        }
        let clause = self.clauses.get(results.len()).copied();
        self.ui.task(&ui::in_progress(self.role, clause));
    }

    /// Prints what the checks of `report` found that was not shown yet, and its verdict, which
    /// names what its certification `held` the connector to.
    fn finish(&mut self, report: &Report, held: &Held) {
        let missed = report.results.iter().skip(self.shown);
        let lines = missed.map(|result| ui::kept_line(result, None, self.ui));
        for line in lines.chain([ui::verdict_line(report, self.role, held, self.ui)]) {
            self.ui.above_waiting(Std::Out, &line);
        }
    }

    /// Prints what `observed` found that was not shown yet: a signal ended its checks, and with
    /// no report to say it in, each line is waited for within the painter's bound.
    fn drained(&mut self, observed: &Observed) {
        let results = observed.results();
        if !self.live || !results.iter().any(applies) {
            return;
        }
        for result in results.iter().skip(self.shown) {
            let line = ui::kept_line(result, None, self.ui);
            self.ui.above_waiting(Std::Out, &line);
        }
    }

    /// How long the clause just found took, as this tick saw it.
    fn took(&mut self) -> Duration {
        let took = self.since.elapsed();
        self.since = Instant::now();
        took
    }
}

/// Whether a clause's result applies to the connector.
fn applies(result: &ClauseResult) -> bool {
    !matches!(result.outcome, Outcome::Inapplicable(_))
}

/// What `reports` amount to together: failed when one failed, else incomplete when one is.
fn verdict(reports: &[Report]) -> Verdict {
    let any = |verdict| reports.iter().any(|report| report.verdict() == verdict);
    if any(Verdict::Failed) {
        Verdict::Failed
    } else if any(Verdict::Incomplete) {
        Verdict::Incomplete
    } else {
        Verdict::Passed
    }
}

/// The exit code of a certification whose reports amount to `verdict`, when `require` is asked.
fn code(verdict: Verdict, require: Require, reports: &[Report]) -> Exit {
    let passed = |report: &Report| {
        report
            .results
            .iter()
            .any(|result| result.outcome == Outcome::Passed)
    };
    match verdict {
        Verdict::Passed => Exit::Success,
        // A report none of whose clauses passed certified nothing, whatever is required.
        Verdict::Incomplete if require == Require::Partial && reports.iter().all(passed) => {
            Exit::Success
        }
        Verdict::Failed | Verdict::Incomplete => Exit::Findings,
    }
}

/// Whether a clause of `report` applies to the connector, rather than none.
fn ran(report: &Report) -> bool {
    report
        .results
        .iter()
        .any(|result| !matches!(result.outcome, Outcome::Inapplicable(_)))
}

/// The connector `text` names: what reads as an endpoint, `scheme://...`, as it is typed, and a
/// path from the root, as the command line takes every path.
fn named(text: String) -> std::io::Result<String> {
    if text.contains("://") {
        return Ok(text);
    }
    let path = crate::args::from_here(text.into())?;
    path.into_os_string().into_string().map_err(|_| {
        let message = "the working directory's path is not UTF-8";
        std::io::Error::new(std::io::ErrorKind::InvalidInput, message)
    })
}

/// The connector the command line names, and how to reach it.
fn target(args: &CertifyArgs, host: &HostArgs) -> Result<Target, Ended> {
    let named = args.target.as_deref().unwrap_or_default();
    // Its id is learned from its handshake: the reference's is only a name for its output.
    let id = ConnectorId::parse("nurt.certify.target")
        .map_err(|error| Ended::Failed(Exit::Usage, error.to_string()))?;
    let usage = |message: &str| Ended::Failed(Exit::Usage, message.to_owned());
    let io = |message: String| Ended::Failed(Exit::Io, message);
    if named.starts_with("grpcs://") {
        Endpoint::parse(named)
            .map_err(|error| usage(&format!("{error}: an endpoint is `grpcs://host:port`")))?;
        if !args.pass_env.is_empty() {
            return Err(usage(
                "--pass-env is for a spawned connector, not an endpoint",
            ));
        }
        let (Some(cert), Some(key), Some(ca)) = (&host.tls_cert, &host.tls_key, &host.tls_ca)
        else {
            return Err(usage(
                "an endpoint needs --tls-cert, --tls-key and --tls-ca",
            ));
        };
        let opening = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .map_err(|error| io(format!("starting the runtime failed: {error}")))?;
        let opened = opening.block_on(nurt::Tls::from_files(cert, key, ca));
        opening.shutdown_background();
        opened.map_err(|error| io(error.to_string()))?;
        let identity = Identity {
            cert: cert.clone(),
            key: key.clone(),
        };
        let reference = ConnectorRef::new(id).endpoint(named);
        return Ok(Target::listening(Remote::new(identity, ca), reference));
    }
    if named.contains("://") {
        return Err(usage("an endpoint is `grpcs://host:port`"));
    }
    // The command line takes the TLS flags all together or none.
    if host.tls_cert.is_some() {
        return Err(usage(
            "--tls-cert, --tls-key and --tls-ca are for an endpoint",
        ));
    }
    let path = Path::new(named);
    // A directory is a directory connector, which the host finds the launcher of.
    if !path.is_file() && !path.is_dir() {
        // Not repeated: what was typed may be an endpoint mistyped, with a credential in it.
        let message = "the connector named is neither a binary's or a directory connector's \
                       path nor an endpoint, `grpcs://host:port`";
        return Err(io(message.to_owned()));
    }
    let executable = path
        .metadata()
        .is_ok_and(|metadata| metadata.permissions().mode() & 0o111 != 0);
    if !executable {
        return Err(io(format!("{named} is not executable")));
    }
    Ok(Target::spawned(
        local(args, host)?,
        granted(host, ConnectorRef::new(id).path(path)),
    ))
}

/// `reference` with what the command line grants its connector, shared among its spawns: a
/// certification spawns its connector many times, at once too.
fn granted(host: &HostArgs, reference: ConnectorRef) -> ConnectorRef {
    let reference = host.allow_read.iter().fold(reference, ConnectorRef::read);
    let reference = host.allow_write.iter().fold(reference, ConnectorRef::write);
    let reference = if host.allow_network {
        reference.network()
    } else {
        reference
    };
    reference.share_access()
}

/// What spawns the connector's binary: inside a sandbox, unless the command line states the
/// binary is trusted.
fn local(args: &CertifyArgs, host: &HostArgs) -> Result<Local, Ended> {
    let granting =
        host.allow_network || !host.allow_read.is_empty() || !host.allow_write.is_empty();
    if host.trust_binaries && granting {
        let message = "--trust-binaries gives a connector your own access: grant it nothing";
        return Err(Ended::Failed(Exit::Usage, message.to_owned()));
    }
    let local = if host.trust_binaries {
        Local::trusting_binaries()
    } else {
        let sandbox = Bubblewrap::new();
        sandbox.usable().map_err(|error| {
            let message =
                format!("{error}; --trust-binaries runs a binary you trust in no sandbox");
            Ended::Failed(Exit::Io, message)
        })?;
        Local::sandboxed(sandbox)
    };
    // What the command line grants is where it lets grants be made, and where no secret
    // directory it names, nor what the host keeps, may be written.
    let local = host.allow_read.iter().fold(local, Local::allow_read);
    let local = host.allow_write.iter().fold(local, Local::allow_write);
    let local = host
        .allow_secret_files
        .iter()
        .fold(local, Local::guarded_dir);
    let kept = crate::host::kept();
    let local = kept.into_iter().fold(local, Local::guarded_dir);
    Ok(args.pass_env.iter().fold(local, Local::env_passthrough))
}

/// Prints `text` on standard output, scrubbed of the configuration's secrets: a closed pipe
/// ends quietly, a terminal that stopped reading is left within its bound, and any other failure
/// is an I/O error, a pipe or file not written within the bound among them.
fn print(text: &str, ui: &Ui) -> Result<(), Ended> {
    print_json(&redactions().scrubbed(text.to_owned()), ui)
}

/// Prints `document`, JSON whose texts were scrubbed before it was encoded, as `print` prints: a
/// scrub of the whole could take its punctuation or a word for an outcome for a secret.
///
/// The write is bounded wherever it goes: the signals' handlers are installed by then, and none
/// is heard while a write blocks.
fn print_json(document: &str, ui: &Ui) -> Result<(), Ended> {
    match written_within(Std::Out, document.to_owned()) {
        Err(late) if late.kind() == std::io::ErrorKind::TimedOut && ui.rich_results() => Ok(()),
        written => printed(written),
    }
}

/// `text` written to standard output, blocking for as long as its reader takes.
fn write_stdout(text: &str) -> std::io::Result<()> {
    let mut stdout = std::io::stdout().lock();
    stdout
        .write_all(text.as_bytes())
        .and_then(|()| stdout.flush())
}

/// How a write ended, for a verb: a closed pipe is no failure, and any other is an I/O error.
fn printed(written: std::io::Result<()>) -> Result<(), Ended> {
    match written {
        Err(error) if error.kind() != std::io::ErrorKind::BrokenPipe => Err(Ended::Unwritten(
            format!("writing to standard output failed: {error}"),
        )),
        _ => Ok(()),
    }
}
