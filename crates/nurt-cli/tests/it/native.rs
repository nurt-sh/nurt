//! `connector install` of a native binary: placed by its name in the host's first connector
//! directory, every directory it makes and the binary its user's alone, in one step, said with
//! its digest; refused where the host would refuse it, saying how to mend that.

use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

use sha2::Digest as _;

use crate::support::{Scratch, example, output_of};
use crate::verbs::memory_document;

/// The example binary `example_name`, copied into the scratch's `built/` as `file`.
fn built(scratch: &Scratch, example_name: &str, file: &str) -> PathBuf {
    let built = scratch.path().join("built");
    std::fs::create_dir_all(&built).expect("the directory the binaries are built in");
    let binary = built.join(file);
    std::fs::copy(example(example_name), &binary).expect("the example copies");
    binary
}

/// `connector install binary`, as JSON, under the file mode creation mask `0002`, which makes
/// what it does not set the mode of writable by its group.
async fn installed(scratch: &Scratch, binary: &Path) -> std::process::Output {
    let mut install = scratch.masked("0002", &["connector", "install", "--output", "json"]);
    install.arg(binary);
    output_of(&mut install).await
}

fn mode(path: &Path) -> u32 {
    let metadata = path.metadata().expect("the path is there");
    metadata.permissions().mode() & 0o7777
}

#[tokio::test]
async fn a_binary_is_placed_privately_in_one_step_and_said_with_its_digest() {
    let scratch = Scratch::new();
    let binary = built(&scratch, "serve_reference", "nurt-connector-memory");
    let first = installed(&scratch, &binary).await;
    assert_eq!(first.status.code(), Some(0), "{first:?}");
    let data = scratch.path().join("data");
    let connectors = data.join("nurt/connectors");
    let placed = connectors.join("nurt-connector-memory");
    let said: serde_json::Value = serde_json::from_slice(&first.stdout).unwrap();
    assert_eq!(said["installed"], placed.display().to_string(), "{said}");
    let bytes = std::fs::read(&binary).unwrap();
    let digest = format!("{:x}", sha2::Sha256::digest(&bytes));
    assert_eq!(said["sha256"], digest, "{said}");
    assert_eq!(std::fs::read(&placed).unwrap(), bytes);
    // Its host sandboxes, so it says where no sandbox can be made here, before a run fails.
    let noted = String::from_utf8_lossy(&first.stderr);
    match nurt_host::Bubblewrap::new().usable() {
        Ok(()) => assert!(!noted.contains("sandbox"), "{noted}"),
        Err(unusable) => assert!(noted.contains(unusable.code()), "{noted}"),
    }
    // Under a mask that leaves the group write, every directory it made is its user's alone.
    for made in [&data, &data.join("nurt"), &connectors, &placed] {
        assert_eq!(mode(made), 0o700, "{}", made.display());
    }
    // Again over itself: a file of its own, renamed over what is there, nothing left beside it.
    let replaced = placed.metadata().unwrap().ino();
    let again = installed(&scratch, &binary).await;
    assert_eq!(again.status.code(), Some(0), "{again:?}");
    assert_ne!(
        placed.metadata().unwrap().ino(),
        replaced,
        "written in place"
    );
    assert_eq!(mode(&placed), 0o700);
    let beside: Vec<String> = std::fs::read_dir(&connectors)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name != "nurt-connector-memory" && name != ".nurt-install.lock")
        .collect();
    assert!(beside.is_empty(), "{beside:?}");
    let mut plain = scratch.masked("0002", &["connector", "install", "--output", "plain"]);
    plain.arg(&binary);
    let said = output_of(&mut plain).await;
    let line = String::from_utf8_lossy(&said.stdout);
    assert!(
        line.contains(&placed.display().to_string()) && line.contains(&digest),
        "{line}"
    );
}

/// A binary the host would refuse, one its group may write, is no refusal of an install of its
/// name, which replaces it and leaves it its user's alone.
#[tokio::test]
async fn a_binary_the_host_would_refuse_is_replaced_by_an_install_of_its_name() {
    let scratch = Scratch::new();
    let binary = built(&scratch, "serve_reference", "nurt-connector-memory");
    let connectors = scratch.path().join("data/nurt/connectors");
    std::fs::create_dir_all(&connectors).unwrap();
    let placed = connectors.join("nurt-connector-memory");
    std::fs::write(&placed, "#!/bin/sh\n").unwrap();
    std::fs::set_permissions(&placed, std::fs::Permissions::from_mode(0o777)).unwrap();
    let replaced = installed(&scratch, &binary).await;
    assert_eq!(replaced.status.code(), Some(0), "{replaced:?}");
    assert_eq!(mode(&placed), 0o700);
    assert_eq!(
        std::fs::read(&placed).unwrap(),
        std::fs::read(&binary).unwrap()
    );
}

#[tokio::test]
async fn a_directory_the_host_would_refuse_is_named_with_how_to_mend_it() {
    let scratch = Scratch::new();
    let binary = built(&scratch, "serve_reference", "nurt-connector-memory");
    let shared = scratch.path().join("shared");
    std::fs::create_dir(&shared).unwrap();
    std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o775)).unwrap();
    let mut install = scratch.bare_command(&["connector", "install", "--output", "json"]);
    install
        .arg("--connectors")
        .arg(shared.join("connectors"))
        .arg(&binary);
    let refused = output_of(&mut install).await;
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    let said: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(said["error"]["code"], "binary_shared", "{said}");
    let message = said["error"]["message"].as_str().expect("text");
    // The host names a directory as it reaches it, every link resolved, as macOS's `/var` is.
    let named = std::fs::canonicalize(&shared)
        .expect("the directory is there")
        .display()
        .to_string();
    assert!(message.contains(&named), "{message}");
    assert!(
        message.contains(&format!("chmod go-w {named}")),
        "{message}"
    );
    assert!(
        !shared.join("connectors").exists(),
        "what the refused install made is removed"
    );
}

#[tokio::test]
async fn what_the_host_would_never_find_or_run_is_refused() {
    let scratch = Scratch::new();
    for (file, code) in [
        ("connector", "binary_name"),
        ("nurt-connector-a.b", "binary_name"),
    ] {
        let binary = built(&scratch, "serve_reference", file);
        let refused = installed(&scratch, &binary).await;
        assert_eq!(refused.status.code(), Some(2), "{file}: {refused:?}");
        let said: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
        assert_eq!(said["error"]["code"], code, "{file}: {said}");
    }
    let binary = built(&scratch, "serve_reference", "nurt-connector-memory");
    let mut wheels = scratch.bare_command(&["connector", "install", "--output", "json"]);
    wheels.arg(&binary).args(["--python", "/usr/bin/python3"]);
    let usage = output_of(&mut wheels).await;
    assert_eq!(usage.status.code(), Some(64), "{usage:?}");
    // A directory connector of that name is no binary to replace.
    let tree = scratch
        .path()
        .join("data/nurt/connectors/nurt-connector-memory");
    std::fs::create_dir_all(tree.join("bin")).unwrap();
    let taken = installed(&scratch, &binary).await;
    assert_eq!(taken.status.code(), Some(2), "{taken:?}");
    let said: serde_json::Value = serde_json::from_slice(&taken.stdout).unwrap();
    assert_eq!(said["error"]["code"], "name_taken", "{said}");
    assert!(tree.join("bin").is_dir(), "the tree is left as it is");
}

/// The host finds what the install placed by its name, and refuses a binary that serves another
/// connector at its handshake, naming both.
#[tokio::test]
async fn the_host_runs_what_is_placed_and_refuses_another_connector_naming_both() {
    let scratch = Scratch::new();
    let sqlite = built(&scratch, "serve_reference", "nurt-connector-sqlite");
    let generator = built(&scratch, "serve_source", "nurt-connector-memory");
    for binary in [&sqlite, &generator] {
        let placed = installed(&scratch, binary).await;
        assert_eq!(placed.status.code(), Some(0), "{placed:?}");
    }
    let document = memory_document(&scratch, "placed", "[{ id: 1 }]");
    let checking = |output: &str| {
        let mut check = scratch.bare_command(&["check", "--trust-binaries", "--output", output]);
        check.arg(&document);
        check
    };
    let refused = output_of(&mut checking("json")).await;
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    let said: serde_json::Value = serde_json::from_slice(&refused.stdout).unwrap();
    let error = &said["error"];
    assert_eq!(error["code"], "handshake_failed", "{said}");
    assert!(
        error["message"]
            .as_str()
            .is_some_and(|message| message.contains("`sh.nurt.memory`")),
        "{said}"
    );
    let causes = error["causes"].to_string();
    assert!(causes.contains("serves `sh.nurt.generator`"), "{said}");
    let plain = output_of(&mut checking("plain")).await;
    let line = String::from_utf8_lossy(&plain.stderr);
    for part in [
        "nurt: placing the source: connector `sh.nurt.memory` did not connect: ",
        "nurt-connector-memory serves `sh.nurt.generator`",
        "; the host's code: handshake_failed",
    ] {
        assert!(line.contains(part), "{line}");
    }
    let memory = built(&scratch, "serve_reference", "nurt-connector-memory");
    let replaced = installed(&scratch, &memory).await;
    assert_eq!(replaced.status.code(), Some(0), "{replaced:?}");
    let checked = output_of(&mut checking("json")).await;
    assert_eq!(checked.status.code(), Some(0), "{checked:?}");
}
