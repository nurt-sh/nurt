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
fn every_path_a_host_flag_takes_is_absolute_from_the_working_directory() {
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
    assert_eq!(host.file, Some(here("host.yaml")));
    assert_eq!(host.connectors, [here("bin")]);
    assert_eq!(host.allow_write, [here("out")]);
    assert_eq!(host.allow_read, [here("in")]);
    assert_eq!(host.allow_secret_files, [here("secrets")]);
    assert_eq!(host.tls_cert, Some(here("pki/host.pem")));
    assert_eq!(host.tls_key, Some(here("pki/host.key")));
    assert_eq!(host.tls_ca, Some(here("pki/ca.pem")));
    // A path given from the root is kept as it is.
    let rooted = parsed(&["--allow-write", "/srv/out", "connectors"]);
    assert_eq!(rooted.host.allow_write, [PathBuf::from("/srv/out")]);
}

#[test]
fn every_path_a_verb_takes_is_absolute_from_the_working_directory() {
    let documents: [(&[&str], fn(Verb) -> Option<PathBuf>); 4] = [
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
            Some(here("nurt.yaml")),
            "{args:?}"
        );
    }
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
    assert_eq!(events, Some(here("events.ndjson")));
    assert_eq!(report, Some(here("out/report.json")));
    let Verb::Init { path } = parsed(&["init"]).verb else {
        panic!("init parses as init");
    };
    assert_eq!(path, here("nurt.yaml"));
    let Verb::Connector {
        action: ConnectorAction::New { into, .. },
    } = parsed(&["connector", "new", "tickets"]).verb
    else {
        panic!("connector new parses as itself");
    };
    assert_eq!(into, std::env::current_dir().expect("a working directory"));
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
    assert_eq!(install.path, here("dist/c-0.1.0-py3-none-any.whl"));
    assert_eq!(install.python, Some(here("venv/bin/python3")));
    assert_eq!(install.requirements, Some(here("requirements.txt")));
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
