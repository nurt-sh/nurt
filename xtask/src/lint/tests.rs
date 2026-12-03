use std::fs;
use std::path::Path;

use super::{findings, lint_tree, target};
use crate::codegen::{FORMS, GENERATED};
use crate::rules::Rule;
use crate::testing::git;

fn write(root: &Path, relative: &str, contents: &str) {
    let path = root.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, contents).unwrap();
}

#[test]
fn reports_findings_with_repository_relative_paths() {
    let root = tempfile::tempdir().unwrap();
    write(
        root.path(),
        "crates/a/src/lib.rs",
        "#![forbid(unsafe_code)]\n// TODO: later\nfn f() {}\n",
    );
    write(root.path(), "crates/a/src/x/mod.rs", "fn g() {}\n");
    write(
        root.path(),
        "fuzz/target/debug/build.rs",
        "// TODO: ignored\n",
    );
    write(root.path(), "crates/a/README.md", "// TODO: not rust\n");

    let found: Vec<(String, Rule)> = lint_tree(root.path(), true)
        .unwrap()
        .into_iter()
        .map(|(path, finding)| (path.display().to_string(), finding.rule))
        .collect();

    assert_eq!(
        found,
        vec![
            ("crates/a/src/lib.rs".to_owned(), Rule::TodoWithoutIssue),
            ("crates/a/src/x/mod.rs".to_owned(), Rule::ModRs),
        ]
    );
}

#[test]
fn a_tree_without_source_roots_is_clean() {
    let root = tempfile::tempdir().unwrap();
    assert!(lint_tree(root.path(), true).unwrap().is_empty());
}

#[test]
fn the_generated_files_are_held_to_no_comment_or_style_rule() {
    for file in [GENERATED, FORMS] {
        let root = tempfile::tempdir().unwrap();
        write(root.path(), file, "// TODO: later\nfn f() {}\n");
        assert!(lint_tree(root.path(), true).unwrap().is_empty(), "{file}");
    }
}

// Generated code is compiled like any other: only what is about its prose is skipped.
#[test]
fn unsafe_code_is_reported_in_every_file_the_generated_one_included() {
    for path in [
        GENERATED,
        "crates/a/src/x.rs",
        "crates/a/tests/it/x.rs",
        "fuzz/fuzz_targets/t.rs",
    ] {
        let root = tempfile::tempdir().unwrap();
        write(
            root.path(),
            path,
            "macro_rules! m {\n    () => {\n        unsafe {}\n    };\n}\n",
        );
        let found: Vec<(String, Rule, usize)> = lint_tree(root.path(), true)
            .unwrap()
            .into_iter()
            .map(|(path, finding)| (path.display().to_string(), finding.rule, finding.line))
            .collect();
        assert_eq!(found, vec![(path.to_owned(), Rule::Unsafe, 3)]);
    }
}

// Only the fuzzing build's output and the generated file are skipped, by their paths: a directory
// that merely shares a name with them holds source like any other.
#[test]
fn a_directory_named_like_build_output_or_generated_code_is_linted() {
    let sibling = Path::new(GENERATED).with_file_name("other.rs");
    for path in [
        "crates/a/src/generated/v1.rs",
        "crates/a/src/target/v1.rs",
        "crates/a/target/v1.rs",
        "xtask/src/generated/v1.rs",
        "fuzz/fuzz_targets/target/v1.rs",
        sibling.to_str().unwrap(),
    ] {
        let root = tempfile::tempdir().unwrap();
        write(root.path(), path, "// TODO: later\nfn f() {}\n");
        let found: Vec<(String, Rule)> = lint_tree(root.path(), true)
            .unwrap()
            .into_iter()
            .map(|(path, finding)| (path.display().to_string(), finding.rule))
            .collect();
        assert_eq!(found, vec![(path.to_owned(), Rule::TodoWithoutIssue)]);
    }
}

/// A repository of one crate, `crates/<name>`, as cargo and git read it.
fn repository(name: &str, lib: &str) -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    git(root.path(), &["init", "--quiet"]);
    write(
        root.path(),
        "Cargo.toml",
        "[workspace]\nmembers = [\"crates/*\"]\n",
    );
    let manifest =
        format!("[package]\nname = \"{name}\"\nversion = \"0.0.0\"\nedition = \"2024\"\n");
    write(root.path(), &format!("crates/{name}/Cargo.toml"), &manifest);
    write(root.path(), &format!("crates/{name}/src/lib.rs"), lib);
    root
}

fn found(root: &Path, own: bool) -> Vec<(String, Rule)> {
    findings(root, own)
        .unwrap()
        .into_iter()
        .map(|(path, finding)| (path.display().to_string(), finding.rule))
        .collect()
}

#[test]
fn a_foreign_root_is_linted() {
    let root = repository("a", "#![forbid(unsafe_code)]\n");
    write(root.path(), "crates/a/src/b/mod.rs", "fn g() {}\n");
    assert_eq!(
        found(root.path(), false),
        vec![("crates/a/src/b/mod.rs".to_owned(), Rule::ModRs)]
    );
}

#[test]
fn a_foreign_root_has_no_audited_crate() {
    let lib = "#[expect(unsafe_code, reason = \"audited\")]\nfn f(p: *const u8) -> u8 {\n    unsafe { *p }\n}\n";
    let root = repository("nurt-adopt", lib);
    let rules = |own| -> Vec<Rule> {
        found(root.path(), own)
            .into_iter()
            .map(|(_, rule)| rule)
            .collect()
    };
    assert!(rules(false).contains(&Rule::Unsafe));
    assert!(rules(false).contains(&Rule::UnforbiddenUnsafe));
    assert!(!rules(true).contains(&Rule::Unsafe));
    assert!(!rules(true).contains(&Rule::UnforbiddenUnsafe));
}

#[test]
fn a_foreign_root_need_not_have_the_engines_other_workspaces_or_records() {
    let root = repository("a", "#![forbid(unsafe_code)]\n");
    assert_eq!(found(root.path(), false), Vec::new());
}

#[test]
fn the_generated_files_are_linted_in_a_foreign_root() {
    let root = repository("a", "#![forbid(unsafe_code)]\n");
    write(root.path(), GENERATED, "// TODO: later\nfn f() {}\n");
    let rules: Vec<Rule> = lint_tree(root.path(), false)
        .unwrap()
        .into_iter()
        .map(|(_, finding)| finding.rule)
        .collect();
    assert_eq!(rules, vec![Rule::TodoWithoutIssue]);
}

#[test]
fn a_foreign_root_with_records_has_the_adr_rule_applied() {
    let root = repository("a", "#![forbid(unsafe_code)]\n");
    write(
        root.path(),
        "docs/adr/0001-a.md",
        "This was amended later.\n",
    );
    assert_eq!(
        found(root.path(), false),
        vec![("docs/adr/0001-a.md".to_owned(), Rule::RecordHistory)]
    );
}

#[test]
fn the_engines_own_root_given_as_a_root_is_own() {
    let own = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let canonical = own.path().canonicalize().unwrap();
    assert_eq!(target(None, own.path()).unwrap(), (canonical.clone(), true));
    let roundabout = own.path().join("../").join(own.path().file_name().unwrap());
    assert_eq!(
        target(Some(roundabout), own.path()).unwrap(),
        (canonical, true)
    );
    let (dir, is_own) = target(Some(other.path().to_path_buf()), own.path()).unwrap();
    assert_eq!((dir, is_own), (other.path().canonicalize().unwrap(), false));
}

#[test]
fn a_root_that_is_missing_is_named_in_the_error() {
    let own = tempfile::tempdir().unwrap();
    let missing = own.path().join("missing");
    let error = target(Some(missing.clone()), own.path()).unwrap_err();
    assert!(format!("{error:#}").contains(&missing.display().to_string()));
}
