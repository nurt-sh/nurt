//! The verbs that inspect or reset a pipeline: init, check, discover, schema, connectors and
//! state reset.

use crate::support::{Scratch, output_of};

/// A document loading `rows` of the memory source's stream `users` into SQLite beside it.
pub(crate) fn memory_document(scratch: &Scratch, name: &str, rows: &str) -> std::path::PathBuf {
    let database = scratch.path().join(format!("{name}.db"));
    scratch.document(
        &format!("{name}.yaml"),
        &format!(
            "version: 1\npipeline: {name}\nsource:\n  connector: sh.nurt.memory\n  config: {{ streams: {{ users: {rows} }} }}\ndestination:\n  connector: sh.nurt.sqlite\n  config: {{ path: {} }}\nstreams:\n  - name: users\n",
            database.display()
        ),
    )
}

pub(crate) fn reference_connectors() -> Scratch {
    Scratch::new()
        .connector("serve_reference", "memory")
        .connector("serve_reference", "sqlite")
        .connector("serve_source", "generator")
}

#[tokio::test]
async fn init_writes_a_starter_that_checks_and_refuses_to_overwrite() {
    let scratch = reference_connectors();
    assert_eq!(scratch.nurt(&["init"]).await.status.code(), Some(0));
    let checked = scratch
        .nurt(&["check", "nurt.yaml", "--output", "json"])
        .await;
    assert_eq!(
        checked.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&checked.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&checked.stdout).unwrap();
    assert_eq!(report["streams"], serde_json::json!(["events"]));
    assert_eq!(scratch.nurt(&["init"]).await.status.code(), Some(74));
}

#[tokio::test]
async fn discover_schema_and_connectors_print_what_they_find() {
    let scratch = reference_connectors();
    let document = memory_document(&scratch, "found", "[{ id: 1 }]");
    let document = document.to_str().unwrap();
    let catalog = scratch
        .nurt(&["discover", document, "--output", "json"])
        .await;
    assert_eq!(catalog.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&catalog.stdout).contains("\"users\""));
    let schema = scratch.nurt(&["schema", "--document"]).await;
    let schema: serde_json::Value = serde_json::from_slice(&schema.stdout).unwrap();
    assert!(schema["properties"]["streams"].is_object());
    let generator = scratch.nurt(&["schema", "sh.nurt.generator"]).await;
    assert_eq!(generator.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&generator.stdout).contains("seed"));
    let listed = scratch.nurt(&["connectors", "--output", "json"]).await;
    let listed: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    let names: Vec<&str> = listed["local"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["name"].as_str())
        .collect();
    assert_eq!(
        names,
        [
            "nurt-connector-generator",
            "nurt-connector-memory",
            "nurt-connector-sqlite"
        ]
    );
}

/// A default host file that cannot be examined fails, where one that is not there is absent.
#[tokio::test]
async fn a_default_host_file_that_cannot_be_read_is_io_where_a_missing_one_is_no_host_file() {
    let scratch = Scratch::new();
    // `$XDG_CONFIG_HOME/nurt/host.yaml` is beneath a file, which is not "absent".
    std::fs::write(scratch.path().join("config"), "a file").unwrap();
    let examined = output_of(&mut scratch.bare_command(&["connectors"])).await;
    assert_eq!(examined.status.code(), Some(74), "{examined:?}");
}

#[tokio::test]
async fn each_verb_prints_a_plain_result_when_asked() {
    let scratch = reference_connectors();
    let document = memory_document(&scratch, "plain", "[{ id: 1 }]");
    let document = document.to_str().unwrap();
    let says = [
        (
            vec!["check", document, "--output", "plain"],
            "ok: pipeline plain loads users",
        ),
        (vec!["discover", document, "--output", "plain"], "users"),
        (
            vec!["connectors", "--output", "plain"],
            "local connectors run trusted",
        ),
        (vec!["init", "--output", "plain"], "wrote nurt.yaml"),
    ];
    for (args, said) in says {
        let output = scratch.nurt(&args).await;
        let text = String::from_utf8_lossy(&output.stdout).into_owned();
        assert_eq!(output.status.code(), Some(0), "{args:?}: {text}");
        assert!(text.contains(said), "{args:?}: {text}");
    }
    assert_eq!(
        scratch.nurt(&["run", document]).await.status.code(),
        Some(0)
    );
    let reset = scratch
        .nurt(&["state", "reset", document, "users", "--output", "plain"])
        .await;
    assert!(String::from_utf8_lossy(&reset.stdout).contains("reset users at epoch"));
    let made = scratch
        .nurt(&["connector", "new", "plainly", "--output", "plain"])
        .await;
    assert!(String::from_utf8_lossy(&made.stdout).contains("nurt-connector-plainly"));
}

/// The reference connectors, and where a listing of them looks: their directory, holding one more
/// by a name no id ends in, and another directory beneath one its group may write.
struct Refusing {
    scratch: Scratch,
    ours: std::path::PathBuf,
    shared: std::path::PathBuf,
    refused: std::path::PathBuf,
}

impl Refusing {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt as _;

        let scratch = reference_connectors();
        let shared = scratch.path().join("shared");
        let refused = shared.join("connectors");
        std::fs::create_dir_all(&refused).expect("the directories are made");
        let writable = std::fs::Permissions::from_mode(0o775);
        std::fs::set_permissions(&shared, writable).expect("its group may write it");
        let ours = scratch.path().join("connectors");
        let memory = ours.join("nurt-connector-memory");
        for copy in [
            refused.join("nurt-connector-memory"),
            ours.join("nurt-connector-a.b"),
        ] {
            std::fs::copy(&memory, copy).expect("the connector copies");
        }
        Self {
            scratch,
            ours,
            shared,
            refused,
        }
    }

    /// `connectors` over both directories, as `output`, with binaries `trusted` or sandboxed.
    fn listing(&self, trusted: bool, output: &str) -> tokio::process::Command {
        let mut listed = self
            .scratch
            .bare_command(&["connectors", "--output", output]);
        listed.arg("--connectors").arg(&self.ours);
        listed.arg("--connectors").arg(&self.refused);
        if trusted {
            listed.arg("--trust-binaries");
        }
        listed
    }
}

/// `connectors` marks each binary the host would refuse with the host's code and why, and says
/// nothing of a sandbox where binaries are trusted.
#[tokio::test]
async fn connectors_marks_each_binary_the_host_would_refuse_with_why() {
    let refusing = Refusing::new();
    let listed = output_of(&mut refusing.listing(true, "json")).await;
    assert_eq!(listed.status.code(), Some(0), "{listed:?}");
    let listed: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    let marked = |path: &std::path::Path| {
        let entries = listed["local"].as_array().expect("a list");
        let entry = entries
            .iter()
            .find(|entry| entry["path"] == path.display().to_string());
        entry.expect("the binary is listed")["refused"].clone()
    };
    let ours = &refusing.ours;
    assert_eq!(
        marked(&ours.join("nurt-connector-memory")),
        serde_json::Value::Null
    );
    let beneath = marked(&refusing.refused.join("nurt-connector-memory"));
    assert_eq!(beneath["code"], "binary_shared", "{listed}");
    let why = beneath["message"].as_str().expect("text");
    // The host names a directory as it reaches it, every link resolved, as macOS's `/var` is.
    let shared = std::fs::canonicalize(&refusing.shared).expect("the directory is there");
    assert!(why.contains(&shared.display().to_string()), "{why}");
    let unnamed = marked(&ours.join("nurt-connector-a.b"));
    assert_eq!(unnamed["code"], "binary_name", "{listed}");
    assert_eq!(listed["sandbox"], serde_json::Value::Null, "{listed}");
}

/// Where its policy sandboxes, `connectors` says whether a sandbox can be made here, as the
/// sandbox itself answers, in JSON and in plain words.
#[tokio::test]
async fn connectors_says_whether_a_sandbox_can_be_made_where_its_policy_sandboxes() {
    let refusing = Refusing::new();
    let sandboxed = output_of(&mut refusing.listing(false, "json")).await;
    assert_eq!(sandboxed.status.code(), Some(0), "{sandboxed:?}");
    let sandboxed: serde_json::Value = serde_json::from_slice(&sandboxed.stdout).unwrap();
    let sandbox = &sandboxed["sandbox"];
    match nurt_host::Bubblewrap::new().usable() {
        Ok(()) => assert_eq!(sandbox["usable"], true, "{sandboxed}"),
        Err(unusable) => {
            assert_eq!(sandbox["usable"], false, "{sandboxed}");
            assert_eq!(sandbox["code"], unusable.code(), "{sandboxed}");
        }
    }
    let plain = output_of(&mut refusing.listing(false, "plain")).await;
    let said = String::from_utf8_lossy(&plain.stdout);
    assert!(
        said.contains("local connectors run in the sandbox, which "),
        "{said}"
    );
    assert!(said.contains("refused: "), "{said}");
}

/// The starter, sandboxed as a host is by default, written into a directory and run from
/// another: its first run leaves the database beside it, where it says it does.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn the_starter_loads_for_real_in_the_sandbox() {
    let usable = nurt_host::Bubblewrap::new().usable();
    if let Err(unusable) = &usable {
        nurt_testkit::process::without_sandbox(unusable);
        return;
    }
    let scratch = Scratch::new()
        .connector("serve_reference", "sqlite")
        .connector("serve_source", "generator");
    let work = scratch.path().join("work");
    std::fs::create_dir(&work).unwrap();
    // Both from the scratch directory, which is not the document's.
    let mut init = scratch.bare_command(&["init", "work/nurt.yaml"]);
    let output = output_of(&mut init).await;
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let connectors = scratch.path().join("connectors");
    let mut run = scratch.bare_command(&[
        "run",
        "work/nurt.yaml",
        "--connectors",
        connectors.to_str().unwrap(),
        "--allow-write",
        work.to_str().unwrap(),
    ]);
    let output = output_of(&mut run).await;
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let database = work.join("starter.db");
    assert!(database.is_file(), "the run left its database");
    let rows: i64 = rusqlite::Connection::open(&database)
        .unwrap()
        .query_row("SELECT count(*) FROM events", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 1000);
}

/// A document loading a row of `users` into SQLite at `path`, its destination's `access` a line
/// of YAML or nothing.
#[cfg(target_os = "linux")]
fn into_sqlite(scratch: &Scratch, name: &str, path: &str, access: &str) -> std::path::PathBuf {
    let body = format!(
        "version: 1\npipeline: {name}\nsource:\n  connector: sh.nurt.memory\n  config: {{ streams: {{ users: [{{ id: 1 }}] }} }}\ndestination:\n  connector: sh.nurt.sqlite\n  config: {{ path: \"{path}\" }}\n{access}streams:\n  - name: users\n"
    );
    scratch.document(&format!("{name}.yaml"), &body)
}

/// `nurt run document`, sandboxed by default, its connectors the scratch's.
#[cfg(target_os = "linux")]
fn run_sandboxed(scratch: &Scratch, document: &std::path::Path) -> tokio::process::Command {
    let connectors = scratch.path().join("connectors");
    let mut run = scratch.bare_command(&["run", document.to_str().expect("a UTF-8 path")]);
    run.arg("--connectors").arg(connectors);
    run
}

/// A destination beneath `/tmp` without a grant fails, as nothing of a connector outlives it
/// there, and one under a grant beneath `/tmp` holds what was committed.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_destination_beneath_tmp_fails_in_the_sandbox_unless_it_is_granted() {
    let usable = nurt_host::Bubblewrap::new().usable();
    if let Err(unusable) = &usable {
        nurt_testkit::process::without_sandbox(unusable);
        return;
    }
    let scratch = reference_connectors();
    let ungranted = format!("/tmp/nurt-ungranted-{}.db", std::process::id());
    let document = into_sqlite(&scratch, "tmp-ungranted", &ungranted, "");
    let mut run = run_sandboxed(&scratch, &document);
    run.args(["--output", "json"]);
    let output = output_of(&mut run).await;
    assert_eq!(
        output.status.code(),
        Some(2),
        "a commit into nothing: {output:?}"
    );
    let said: serde_json::Value = serde_json::from_slice(&output.stdout).expect("JSON");
    assert_eq!(said["error"]["kind"], "config", "{said}");
    assert!(
        !std::path::Path::new(&ungranted).exists(),
        "nothing reached the host"
    );
    let granted = tempfile::tempdir_in("/tmp").unwrap();
    let kept = granted.path().join("kept.db");
    let access = format!(
        "  access: {{ write: [\"{}\"] }}\n",
        granted.path().display()
    );
    let document = into_sqlite(&scratch, "tmp-granted", kept.to_str().unwrap(), &access);
    let mut run = run_sandboxed(&scratch, &document);
    run.args(["--allow-write", granted.path().to_str().unwrap()]);
    let output = output_of(&mut run).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let rows: i64 = rusqlite::Connection::open(&kept)
        .unwrap()
        .query_row("SELECT count(*) FROM users", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 1, "a grant beneath /tmp holds what was committed");
}

/// A document's relative paths are its directory's, wherever `nurt run` runs from: its `access`
/// grants `data` beside it, and its destination, started there, writes `data/kept.db`, a path
/// of its own configuration, into that grant.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_document_s_relative_paths_are_its_directory_s_wherever_it_runs_from() {
    use std::os::unix::fs::PermissionsExt as _;

    let usable = nurt_host::Bubblewrap::new().usable();
    if let Err(unusable) = &usable {
        nurt_testkit::process::without_sandbox(unusable);
        return;
    }
    let scratch = reference_connectors();
    let pipeline = scratch.path().join("pipeline");
    let data = pipeline.join("data");
    std::fs::create_dir_all(&data).unwrap();
    // The destination refuses a directory its group may write, whatever the umask made.
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o700)).unwrap();
    let access = "  access: { write: [data] }\n";
    let body = format!(
        "version: 1\npipeline: relative\nsource:\n  connector: sh.nurt.memory\n  config: {{ streams: {{ users: [{{ id: 1 }}] }} }}\ndestination:\n  connector: sh.nurt.sqlite\n  config: {{ path: data/kept.db }}\n{access}streams:\n  - name: users\n"
    );
    std::fs::write(pipeline.join("nurt.yaml"), body).unwrap();
    // From the scratch directory, which is not the document's.
    let mut run = run_sandboxed(&scratch, std::path::Path::new("pipeline/nurt.yaml"));
    run.args(["--allow-write", data.to_str().unwrap()]);
    let output = output_of(&mut run).await;
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let rows: i64 = rusqlite::Connection::open(data.join("kept.db"))
        .unwrap()
        .query_row("SELECT count(*) FROM users", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        rows, 1,
        "the grant beside the document holds what was committed"
    );
    assert!(!scratch.path().join("data").exists(), "{stderr}");
}

/// A path holding bytes that are no text is reported, where a file system takes such a name, as
/// macOS's does not.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_path_that_is_not_text_is_reported_and_never_panics() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt as _;

    let scratch = reference_connectors();
    let connectors = scratch.path().join("connectors");
    let unnamed = OsStr::from_bytes(b"nurt-connector-\xff");
    std::fs::write(connectors.join(unnamed), "").unwrap();
    let listed = scratch.nurt(&["connectors", "--output", "json"]).await;
    assert_eq!(listed.status.code(), Some(0), "{listed:?}");
    let listed: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(
        listed["local"].as_array().map(Vec::len),
        Some(4),
        "{listed}"
    );
    let mut init = scratch.bare_command(&["init"]);
    init.arg(OsStr::from_bytes(b"bad\xff.yaml"))
        .args(["--output", "json"]);
    let initialized = output_of(&mut init).await;
    assert_eq!(initialized.status.code(), Some(0), "{initialized:?}");
    let wrote: serde_json::Value = serde_json::from_slice(&initialized.stdout).unwrap();
    assert!(wrote["wrote"].is_string(), "{wrote}");
    let elsewhere = scratch.path().join(OsStr::from_bytes(b"connectors-\xff"));
    std::fs::create_dir(&elsewhere).unwrap();
    for name in ["memory", "sqlite"] {
        let file = format!("nurt-connector-{name}");
        std::fs::copy(connectors.join(&file), elsewhere.join(&file)).unwrap();
    }
    let document = memory_document(&scratch, "bytes", "[{ id: 1 }]");
    let mut check =
        scratch.bare_command(&["check", document.to_str().unwrap(), "--trust-binaries"]);
    check
        .arg("--connectors")
        .arg(&elsewhere)
        .args(["--output", "json"]);
    let checked = output_of(&mut check).await;
    assert_eq!(checked.status.code(), Some(0), "{checked:?}");
    let checked: serde_json::Value = serde_json::from_slice(&checked.stdout).unwrap();
    assert!(
        checked["source"]["placement"]["process"]["path"].is_string(),
        "{checked}"
    );
}

#[tokio::test]
async fn a_host_file_with_a_flag_over_it_says_what_the_host_allows() {
    let scratch = reference_connectors();
    let dir = scratch.path().join("connectors");
    let elsewhere = scratch.path().join("elsewhere");
    std::fs::create_dir(&elsewhere).unwrap();
    // The file finds no connector; the flag `Scratch::command` passes stands in place of it.
    let named = elsewhere.display();
    let text = format!("connectors: [{named}]\nallow_read: [/data]\n");
    let file = scratch.document("host.yaml", &text);
    let listed = scratch
        .nurt(&[
            "connectors",
            "--output",
            "json",
            "--host",
            file.to_str().unwrap(),
        ])
        .await;
    let listed: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(
        listed["local"].as_array().map(Vec::len),
        Some(3),
        "{listed}"
    );
    assert_eq!(
        listed["local"][0]["path"],
        serde_json::json!(dir.join("nurt-connector-generator"))
    );
    // A host file found at its default place holds where nothing else says.
    let defaulted = Scratch::new();
    let config = defaulted.path().join("config/nurt");
    std::fs::create_dir_all(&config).unwrap();
    std::fs::write(
        config.join("host.yaml"),
        "trust_binaries: true\nconnectors: [/nowhere]\n",
    )
    .unwrap();
    let listed = output_of(&mut defaulted.bare_command(&["connectors", "--output", "json"])).await;
    let listed: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(listed["sandboxed"], false, "{listed}");
    assert_eq!(
        listed["local"].as_array().map(Vec::len),
        Some(0),
        "{listed}"
    );
    let broken = scratch.document("broken.yaml", "conectors: [/opt]\n");
    let refused = scratch
        .nurt(&["connectors", "--host", broken.to_str().unwrap()])
        .await;
    assert_eq!(
        refused.status.code(),
        Some(2),
        "a host file that is wrong is config"
    );
    let absent = scratch.nurt(&["connectors", "--host", "absent.yaml"]).await;
    assert_eq!(
        absent.status.code(),
        Some(74),
        "a host file that cannot be read is I/O"
    );
}

#[tokio::test]
async fn with_no_host_file_or_flag_connectors_come_from_the_default_directory() {
    let scratch = Scratch::new();
    let connectors = scratch.path().join("data/nurt/connectors");
    std::fs::create_dir_all(&connectors).unwrap();
    std::fs::write(connectors.join("nurt-connector-sample"), "").unwrap();
    let listed = output_of(&mut scratch.bare_command(&["connectors", "--output", "json"])).await;
    assert_eq!(listed.status.code(), Some(0));
    let listed: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    assert_eq!(
        listed["sandboxed"], true,
        "the default host is sandboxed: {listed}"
    );
    assert_eq!(
        listed["local"][0]["name"], "nurt-connector-sample",
        "{listed}"
    );
}

#[tokio::test]
async fn a_secret_the_host_does_not_allow_is_refused_naming_what_allows_it() {
    let scratch = reference_connectors();
    let rows = r#"[{ id: 1, token: "${env:NURT_UNALLOWED_TOKEN}" }]"#;
    let document = memory_document(&scratch, "unallowed", rows);
    let document = document.to_str().unwrap();
    let refused = output_of(&mut scratch.command(&["check", document, "--output", "json"])).await;
    assert_eq!(
        refused.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let said: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    // The variable's name is no secret: it is named, with the flag and the key that allow it.
    let causes = serde_json::to_string_pretty(&said["error"]["causes"]).unwrap();
    insta::assert_snapshot!("secret_refused", causes);
}

#[tokio::test]
async fn a_document_asking_the_network_of_a_host_that_does_not_allow_it_is_refused() {
    let scratch = reference_connectors();
    let database = scratch.path().join("net.db");
    let document = scratch.document(
        "net.yaml",
        &format!(
            "version: 1\npipeline: net\nsource:\n  connector: sh.nurt.memory\n  config: {{ streams: {{ users: [{{ id: 1 }}] }} }}\n  access: {{ network: true }}\ndestination:\n  connector: sh.nurt.sqlite\n  config: {{ path: {} }}\nstreams:\n  - name: users\n",
            database.display()
        ),
    );
    let document = document.to_str().unwrap();
    // Sandboxed, so the document's asking is the operator's to allow.
    let refused =
        output_of(&mut scratch.bare_command(&["check", document, "--output", "json"])).await;
    assert_eq!(
        refused.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&refused.stderr)
    );
    let said: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(said["error"]["code"], "placement_refused", "{said}");
    // It names the side that asked, and what allows it on the command line and in a host file.
    let message = said["error"]["message"].as_str().expect("a message");
    insta::assert_snapshot!("network_refused", message);
    let found = output_of(&mut scratch.command(&["discover", document, "--output", "json"])).await;
    assert_eq!(
        found.status.code(),
        Some(0),
        "trusting the binaries grants the network"
    );
}

#[tokio::test]
async fn state_reset_resets_what_a_run_committed() {
    let scratch = reference_connectors();
    let document = memory_document(&scratch, "kept", "[{ id: 1 }, { id: 2 }]");
    let document = document.to_str().unwrap();
    assert_eq!(
        scratch.nurt(&["run", document]).await.status.code(),
        Some(0)
    );
    let reset = scratch
        .nurt(&["state", "reset", document, "users", "--output", "json"])
        .await;
    assert_eq!(reset.status.code(), Some(0));
    let reset: serde_json::Value = serde_json::from_slice(&reset.stdout).unwrap();
    // Each stream by its identity, which streams shown alike do not share.
    let users = serde_json::json!([{ "namespace": null, "name": "users" }]);
    assert_eq!(reset["streams"], users);
    assert_eq!(reset["dropped"], serde_json::json!([]));
    let args = [
        "state", "reset", document, "users", "--tables", "--output", "json",
    ];
    let reset = scratch.nurt(&args).await;
    assert_eq!(reset.status.code(), Some(0));
    let reset: serde_json::Value = serde_json::from_slice(&reset.stdout).unwrap();
    // Each table by its path, as state records it: its segments, or its namespace and segments.
    assert_eq!(reset["dropped"], serde_json::json!([["users"]]), "{reset}");
}

/// Plants state of another format, which no run reads, for `pipeline` in the SQLite database of
/// its name in the scratch; the records it changed.
fn planted(scratch: &Scratch, pipeline: &str) -> usize {
    let database = rusqlite::Connection::open(scratch.path().join(format!("{pipeline}.db")))
        .expect("the database opens");
    database
        .execute(
            "UPDATE _nurt_state SET value = CAST('{\"v\":6}' AS BLOB) WHERE pipeline = ?1",
            [pipeline],
        )
        .expect("the state is planted")
}

#[tokio::test]
async fn state_reset_all_asks_for_its_drop_in_words_and_resets_only_state_no_run_reads() {
    let scratch = reference_connectors();
    let document = memory_document(&scratch, "whole", "[{ id: 1 }, { id: 2 }]");
    let document = document.to_str().unwrap();
    assert_eq!(
        scratch.nurt(&["run", document]).await.status.code(),
        Some(0)
    );
    // The drop is asked for in words, and with no stream beside it.
    for refused in [
        vec!["state", "reset", document, "--all"],
        vec!["state", "reset", document, "users", "--all", "--tables"],
    ] {
        let code = scratch.nurt(&refused).await.status.code();
        assert_ne!(code, Some(0), "{refused:?}");
    }
    // State a run reads is reset stream by stream, and the refusal says how.
    let args = [
        "state", "reset", document, "--all", "--tables", "--output", "json",
    ];
    let refused = scratch.nurt(&args).await;
    assert_ne!(refused.status.code(), Some(0));
    let said: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(said["error"]["code"], "reset_readable", "{said}");
    let message = said["error"]["message"].as_str().expect("text");
    assert!(message.contains("<streams> --tables"), "{said}");
    assert_eq!(
        scratch.nurt(&["run", document]).await.status.code(),
        Some(0)
    );
    // State of another format, which no run reads, is reset with every table of the pipeline.
    assert!(planted(&scratch, "whole") > 0);
    let reset = scratch.nurt(&args).await;
    assert_eq!(
        reset.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&reset.stderr)
    );
    let reset: serde_json::Value = serde_json::from_slice(&reset.stdout).unwrap();
    assert_eq!(reset["dropped"], serde_json::json!(["users"]), "{reset}");
    assert!(
        reset["deleted"].as_u64().is_some_and(|deleted| deleted > 0),
        "{reset}"
    );
    assert!(reset["epoch"].is_u64(), "{reset}");
    // The next run loads the stream again from its beginning.
    assert_eq!(
        scratch.nurt(&["run", document]).await.status.code(),
        Some(0)
    );
    // In plain words, a count of one is said in the singular.
    assert!(planted(&scratch, "whole") > 0);
    let plain = [
        "state", "reset", document, "--all", "--tables", "--output", "plain",
    ];
    let reset = scratch.nurt(&plain).await;
    let said = String::from_utf8_lossy(&reset.stdout);
    assert_eq!(reset.status.code(), Some(0), "{said}");
    assert!(said.contains(": 1 table dropped, "), "{said}");
}
