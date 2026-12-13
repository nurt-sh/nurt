use std::path::PathBuf;

use clap::Parser as _;

use super::{Cli, ConnectorAction, StateAction, Verb};

/// `path` taken from the working directory, as a shell user means a relative path.
fn here(path: &str) -> PathBuf {
    std::env::current_dir()
        .expect("a working directory")
        .join(path)
}

fn parsed(args: &[&str]) -> Cli {
    Cli::try_parse_from([&["nurt"][..], args].concat()).expect("the command line parses")
}

#[test]
fn the_host_s_grants_and_connector_directories_are_absolute_from_the_working_directory() {
    let cli = parsed(&[
        "--host",
        "host.yaml",
        "--connectors",
        "bin",
        "--allow-write",
        "out",
        "--allow-read",
        "./in",
        "--allow-secret-files",
        "secrets",
        "--tls-cert",
        "pki/host.pem",
        "--tls-key",
        "pki/host.key",
        "--tls-ca",
        "pki/ca.pem",
        "connectors",
    ]);
    let host = cli.host;
    // What the sandbox and the secret resolver are given, which take paths from the root.
    assert_eq!(host.connectors, [here("bin")]);
    assert_eq!(host.allow_write, [here("out")]);
    assert_eq!(host.allow_read, [here("in")]);
    assert_eq!(host.allow_secret_files, [here("secrets")]);
    // Files the command line opens itself, from where it runs, and names as they were typed.
    assert_eq!(host.file, Some(PathBuf::from("host.yaml")));
    assert_eq!(host.tls_cert, Some(PathBuf::from("pki/host.pem")));
    assert_eq!(host.tls_key, Some(PathBuf::from("pki/host.key")));
    assert_eq!(host.tls_ca, Some(PathBuf::from("pki/ca.pem")));
    // A path given from the root is kept as it is.
    let rooted = parsed(&["--allow-write", "/srv/out", "connectors"]);
    assert_eq!(rooted.host.allow_write, [PathBuf::from("/srv/out")]);
}

/// A path as it was typed, which the command line shows so and opens from where it runs.
fn typed(path: &str) -> PathBuf {
    PathBuf::from(path)
}

/// The document a verb names, where it names one.
type DocumentOf = fn(Verb) -> Option<PathBuf>;

#[test]
fn each_verb_s_document_is_kept_as_it_was_typed() {
    let documents: [(&[&str], DocumentOf); 4] = [
        (&["check", "nurt.yaml"], |verb| match verb {
            Verb::Check { document } => Some(document),
            _ => None,
        }),
        (&["discover", "nurt.yaml"], |verb| match verb {
            Verb::Discover { document } => Some(document),
            _ => None,
        }),
        (&["run", "nurt.yaml"], |verb| match verb {
            Verb::Run { document, .. } => Some(document),
            _ => None,
        }),
        (
            &["state", "reset", "nurt.yaml", "--all", "--tables"],
            |verb| match verb {
                Verb::State {
                    action: StateAction::Reset { document, .. },
                } => Some(document),
                _ => None,
            },
        ),
    ];
    for (args, document) in documents {
        assert_eq!(
            document(parsed(args).verb),
            Some(typed("nurt.yaml")),
            "{args:?}"
        );
    }
}

#[test]
fn every_other_path_a_verb_takes_is_kept_as_it_was_typed() {
    let Verb::Run { events, report, .. } = parsed(&[
        "run",
        "nurt.yaml",
        "--events",
        "events.ndjson",
        "--report",
        "out/report.json",
    ])
    .verb
    else {
        panic!("run parses as run");
    };
    assert_eq!(events, Some(typed("events.ndjson")));
    assert_eq!(report, Some(typed("out/report.json")));
    let Verb::Init { path } = parsed(&["init"]).verb else {
        panic!("init parses as init");
    };
    assert_eq!(path, typed("nurt.yaml"));
    let Verb::Connector {
        action: ConnectorAction::New { into, .. },
    } = parsed(&["connector", "new", "tickets"]).verb
    else {
        panic!("connector new parses as itself");
    };
    assert_eq!(into, typed("."));
    let Verb::Connector {
        action: ConnectorAction::Install(install),
    } = parsed(&[
        "connector",
        "install",
        "dist/c-0.1.0-py3-none-any.whl",
        "--python",
        "venv/bin/python3",
        "--requirements",
        "requirements.txt",
    ])
    .verb
    else {
        panic!("connector install parses as itself");
    };
    assert_eq!(install.path, typed("dist/c-0.1.0-py3-none-any.whl"));
    assert_eq!(install.python, Some(typed("venv/bin/python3")));
    assert_eq!(install.requirements, Some(typed("requirements.txt")));
}

#[test]
fn standard_streams_and_a_program_named_alone_are_kept_as_they_are_typed() {
    let Verb::Run { events, .. } = parsed(&["run", "nurt.yaml", "--events", "-"]).verb else {
        panic!("run parses as run");
    };
    assert_eq!(events, Some(PathBuf::from("-")));
    let Verb::Connector {
        action: ConnectorAction::Install(install),
    } = parsed(&["connector", "install", "c.whl", "--python", "python3.12"]).verb
    else {
        panic!("connector install parses as itself");
    };
    // A program named alone is looked up on `PATH`, where it runs.
    assert_eq!(install.python, Some(PathBuf::from("python3.12")));
}

#[test]
fn a_reset_reads_its_streams_as_they_show_or_by_their_identity() {
    let reset =
        |args: &[&str]| match parsed(&[&["state", "reset", "nurt.yaml"][..], args].concat()).verb {
            Verb::State {
                action:
                    StateAction::Reset {
                        streams,
                        namespace,
                        no_namespace,
                        ..
                    },
            } => (streams, namespace, no_namespace),
            _ => panic!("state reset parses as itself"),
        };
    assert_eq!(reset(&["a.b.c"]), (vec!["a.b.c".to_owned()], None, false));
    assert_eq!(
        reset(&["--namespace", "a.b", "c", "d"]),
        (
            vec!["c".to_owned(), "d".to_owned()],
            Some("a.b".to_owned()),
            false
        )
    );
    assert_eq!(
        reset(&["a.b.c", "--no-namespace"]),
        (vec!["a.b.c".to_owned()], None, true)
    );
    // One reading for the whole reset, and none for a reset of the whole pipeline.
    let refused = |args: &[&str]| {
        let args = [&["nurt", "state", "reset", "nurt.yaml"][..], args].concat();
        Cli::try_parse_from(args).is_err()
    };
    assert!(refused(&["c", "--namespace", "a", "--no-namespace"]));
    assert!(refused(&["--namespace", "a"]));
    assert!(refused(&["--all", "--tables", "--no-namespace"]));
}
