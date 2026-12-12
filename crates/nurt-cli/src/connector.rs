//! `nurt connector new` and `install`: a connector project whose certify test passes on its
//! first run, and a native connector's binary placed, or a Python connector's wheel installed as
//! a directory connector.

mod install;

use std::path::Path;

use tokio::io::AsyncWriteExt as _;

use crate::Exit;
use crate::args::{HostArgs, InstallArgs, Lang};
use crate::output::{self, Failure, Mode};
use crate::ui::{self, Ui};
use install::{InstallError, Installation};

/// A language's project: its files, each path and text naming the connector `greetings`, and
/// the names it gives a type or takes from what it imports, which a connector of one of them
/// would collide with.
struct Template {
    files: &'static [(&'static str, &'static str)],
    reserved: &'static [&'static str],
    /// The command that runs its certify test.
    certified_by: &'static str,
}

const RUST: Template = Template {
    files: &[
        (
            "Cargo.toml",
            include_str!("../templates/rust/Cargo.toml.template"),
        ),
        ("src/lib.rs", include_str!("../templates/rust/src/lib.rs")),
        (
            "src/main.rs",
            include_str!("../templates/rust/src/main.rs.template"),
        ),
    ],
    reserved: &[
        "Self",
        "Config",
        "People",
        "Result",
        "Streams",
        "Emitter",
        "Partition",
        "StreamSpec",
        "StreamName",
        "ReadStream",
        "ConnectContext",
        "ConnectorError",
        "SourceConnector",
    ],
    certified_by: "cargo test",
};

const PYTHON: Template = Template {
    files: &[
        (
            "pyproject.toml",
            include_str!("../templates/python/pyproject.toml"),
        ),
        ("README.md", include_str!("../templates/python/README.md")),
        (
            "src/nurt_connector_greetings/__init__.py",
            include_str!("../templates/python/src/nurt_connector_greetings/__init__.py"),
        ),
        (
            "tests/test_certify.py",
            include_str!("../templates/python/tests/test_certify.py"),
        ),
    ],
    // Its own names, what it imports, and the constants a class may not be named.
    reserved: &[
        "Config", "Cursor", "Iterator", "Position", "None", "True", "False",
    ],
    certified_by: "pytest",
};

/// `name` in upper camel case, as the connector's type is named.
fn camel_case(name: &str) -> String {
    name.split('_')
        .map(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .map(|first| first.to_ascii_uppercase().to_string() + chars.as_str())
                .unwrap_or_default()
        })
        .collect()
}

/// Writes `template`'s files, named for `name`, into `project`.
async fn written(
    project: &Path,
    template: &Template,
    name: &str,
    camel: &str,
) -> Result<(), Failure> {
    let named = |text: &str| text.replace("greetings", name).replace("Greetings", camel);
    for (file, text) in template.files {
        let file = named(file);
        let path = project.join(&file);
        let writing = async {
            if let Some(directory) = path.parent() {
                tokio::fs::create_dir_all(directory).await?;
            }
            let mut opened = tokio::fs::File::create(&path).await?;
            opened.write_all(named(text).as_bytes()).await?;
            opened.flush().await
        };
        writing
            .await
            .map_err(|error| Failure::io(&format!("writing {file}"), &error))?;
    }
    Ok(())
}

/// Writes project `nurt-connector-<name>`, in `lang`, beneath `into`.
pub(crate) async fn new(
    name: &str,
    lang: Lang,
    into: &Path,
    mode: Mode,
    ui: &Ui,
) -> Result<Exit, Failure> {
    let lower = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    if !name.starts_with(|c: char| c.is_ascii_lowercase()) || !name.chars().all(lower) {
        return Err(Failure::usage(
            "a connector's name is lower-case letters, digits and `_`, starting with a letter",
        ));
    }
    let template = match lang {
        Lang::Rust => &RUST,
        Lang::Python => &PYTHON,
    };
    let camel = camel_case(name);
    if template.reserved.contains(&camel.as_str()) {
        return Err(Failure::usage(format!(
            "a connector named {name} would collide with the scaffold's own {camel}"
        )));
    }
    let project = into.join(format!("nurt-connector-{name}"));
    tokio::fs::create_dir(&project)
        .await
        .map_err(|error| Failure::io(&format!("creating {}", project.display()), &error))?;
    if let Err(failure) = written(&project, template, name, &camel).await {
        // A project left half written would refuse the next attempt.
        tokio::fs::remove_dir_all(&project).await.ok();
        return Err(failure);
    }
    let plain = || {
        vec![format!(
            "wrote {}; `{}` certifies it",
            project.display(),
            template.certified_by
        )]
    };
    let wrote = project.display().to_string();
    let rich = || {
        let next = [format!(
            "cd {} && {}",
            project.display(),
            template.certified_by
        )];
        ui::created(&project, &next, ui)
    };
    let json = serde_json::json!({ "wrote": wrote });
    output::result(ui, mode, None, plain, rich, &json).await?;
    Ok(Exit::Success)
}

/// Installs the connector `args` names in the first connector directory the host's policy names:
/// a wheel, by its `.whl` name, and any other file as a native binary.
pub(crate) async fn install(
    args: InstallArgs,
    host: &HostArgs,
    mode: Mode,
    ui: &Ui,
) -> Result<Exit, Failure> {
    let policy = crate::host::policy(host).await?;
    let Some(connectors) = policy.connectors.first() else {
        return Err(Failure::usage(
            "there is no connector directory to install into: name one with --connectors",
        ));
    };
    let whl = args
        .path
        .extension()
        .is_some_and(|extension| extension == "whl");
    if !whl && (args.python.is_some() || args.requirements.is_some()) {
        return Err(Failure::usage(format!(
            "--python and --requirements are a wheel's, and {} is a native binary, its name not \
             ending in .whl",
            args.path.display()
        )));
    }
    if whl {
        wheel(args, connectors, mode, ui).await?;
    } else {
        binary(&args.path, connectors, mode, ui).await?;
    }
    unsandboxable(&policy).await;
    Ok(Exit::Success)
}

/// Installs the wheel `args` names in the connector directory `connectors`, and says where its
/// tree lies.
async fn wheel(args: InstallArgs, connectors: &Path, mode: Mode, ui: &Ui) -> Result<(), Failure> {
    let installation = Installation {
        wheel: args.path,
        python: args.python,
        requirements: args.requirements,
        connectors: connectors.to_owned(),
    };
    let installed = install::install(&installation).await?;
    if let Some(left) = &installed.left {
        output::note(&format!("nurt: {left}"));
    }
    let tree = installed.tree;
    let plain = || vec![format!("installed {}", tree.display())];
    let rich = || ui::created(&tree, &[], ui);
    let json = serde_json::json!({ "installed": tree.display().to_string() });
    output::result(ui, mode, None, plain, rich, &json).await
}

/// Places the native binary at `path` in the connector directory `connectors`, and says where
/// it lies and its digest.
async fn binary(path: &Path, connectors: &Path, mode: Mode, ui: &Ui) -> Result<(), Failure> {
    let placed = install::place(path, connectors).await?;
    let (at, digest) = (placed.path.display().to_string(), placed.digest.to_string());
    let plain = || vec![format!("installed {at} sha256 {digest}")];
    let rich = || ui::installed(&placed.path, &digest, ui);
    let json = serde_json::json!({ "installed": at, "sha256": digest });
    output::result(ui, mode, None, plain, rich, &json).await
}

/// Says why, where `policy` runs local connectors in the sandbox and this machine cannot make
/// it: what was installed would not run, and a user learns that here rather than when a run
/// fails.
async fn unsandboxable(policy: &nurt::HostFile) {
    let Some(Err(error)) = crate::host::sandbox(policy).await else {
        return;
    };
    let code = error.code().map_or("", nurt::Code::as_str);
    let hint = ui::code_hint(code).map_or_else(String::new, |hint| format!("; hint: {hint}"));
    output::note(&format!(
        "nurt: the host runs local connectors in the sandbox, which this machine cannot make \
         ({code}): {error}{hint}"
    ));
}

impl From<InstallError> for Failure {
    fn from(error: InstallError) -> Self {
        // A file that could not be read or written fails as I/O, and every refusal as config.
        let exit = if error.code() == "io" {
            Exit::Io
        } else {
            Exit::Config
        };
        let mut message = error.to_string();
        let mut cause = std::error::Error::source(&error);
        while let Some(source) = cause {
            message.push_str(": ");
            message.push_str(&source.to_string());
            cause = source.source();
        }
        Self::coded(exit, error.code(), message)
    }
}
