use std::fs;
use std::path::{Path, PathBuf};

use super::check;
use crate::rules::Rule;

fn record(root: &Path, name: &str, text: &str) {
    write(root, &format!("docs/adr/{name}"), text);
}

/// Writes `text` at `path`, relative to `root`, making its directories.
fn write(root: &Path, path: &str, text: &str) {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

/// The paths and rules of every finding under `root`, in order.
fn found(root: &Path) -> Vec<(PathBuf, Rule)> {
    check(root)
        .unwrap()
        .into_iter()
        .map(|(path, finding)| (path, finding.rule))
        .collect()
}

#[test]
fn a_record_in_any_directory_of_records_beneath_docs_is_checked() {
    let root = tempfile::tempdir().unwrap();
    write(
        root.path(),
        "docs/connectors/x/adr/0001-a.md",
        "Building M2a surfaced decisions.\n",
    );
    // A directory of another name holds no records, nor does one beside `docs`.
    write(
        root.path(),
        "docs/connectors/x/notes/0002-b.md",
        "M4d is split.\n",
    );
    write(root.path(), "adr/0003-c.md", "M4d is split.\n");
    assert_eq!(
        found(root.path()),
        [(
            PathBuf::from("docs/connectors/x/adr/0001-a.md"),
            Rule::RecordHistory
        )]
    );
}

#[test]
fn two_records_of_one_number_fail_naming_both_wherever_they_are() {
    let root = tempfile::tempdir().unwrap();
    record(root.path(), "0001-a.md", "A rule.\n");
    record(root.path(), "0002-b.md", "A rule.\n");
    write(root.path(), "docs/connectors/x/adr/0001-c.md", "A rule.\n");
    write(root.path(), "docs/connectors/x/adr/0003-d.md", "A rule.\n");
    let findings = check(root.path()).unwrap();
    let [(path, finding)] = findings.as_slice() else {
        panic!("one finding, of the number used twice: {findings:?}");
    };
    assert_eq!(path, Path::new("docs/connectors/x/adr/0001-c.md"));
    assert_eq!(finding.rule, Rule::RecordNumber);
    assert!(
        finding.message.contains("docs/adr/0001-a.md"),
        "{finding:?}"
    );
    // Within one directory alike.
    record(root.path(), "1-e.md", "A rule.\n");
    let numbered = found(root.path());
    assert_eq!(numbered.len(), 2, "{numbered:?}");
    assert!(numbered.iter().all(|(_, rule)| *rule == Rule::RecordNumber));
}

#[test]
fn the_engines_own_records_give_the_findings_they_give() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask sits one level below the repository root");
    assert_eq!(found(root), Vec::new());
}

/// The lines `check` finds a change narrated on, in one record holding `text`.
fn flagged(text: &str) -> Vec<usize> {
    let root = tempfile::tempdir().unwrap();
    record(root.path(), "0001-a.md", text);
    check(root.path())
        .unwrap()
        .into_iter()
        .map(|(path, finding)| {
            assert_eq!(path, Path::new("docs/adr/0001-a.md"));
            assert_eq!(finding.rule, Rule::RecordHistory);
            finding.line
        })
        .collect()
}

#[test]
fn a_record_that_narrates_a_change_is_refused_where_it_does() {
    let cases: &[(&str, &[usize])] = &[
        ("Status: accepted, 2026-09-23; amended 2026-09-25.\n", &[1]),
        (
            "- A bullet.\n  - Amended 2026-10-03 (ADR 0046): ids are long.\n",
            &[2],
        ),
        ("A rule.\n(Superseded by ADR 0038: one limit.)\n", &[2]),
        ("This supersedes ADR 0015 where it says so.\n", &[1]),
        ("The rule, superseded\nby ADR 0039, stays.\n", &[1]),
        ("This ADR amends both.\n", &[1]),
        ("ADR 0045 is amended by this one.\n", &[1]),
        (
            "  - Buffers are checked.\n    (ADR 0038 replaces the check of each buffer.)\n",
            &[2],
        ),
        (
            "(ADR 0039 keeps a signal as its partition's state.)\n",
            &[1],
        ),
        ("It is reserved before it is built since ADR 0040.\n", &[1]),
        ("A third,\nSince ADR 0040 it is reserved.\n", &[2]),
        (
            "And what replay stages, which ADR 0045 reserves since.\n",
            &[1],
        ),
    ];
    for (text, lines) in cases {
        assert_eq!(flagged(text), lines.to_vec(), "{text:?}");
    }
}

#[test]
fn a_record_that_names_a_milestone_or_a_spec_section_is_refused_where_it_does() {
    let cases: &[(&str, &[usize])] = &[
        ("Building M2a surfaced decisions.\n", &[1]),
        ("Each is a plan's worth.\nM4d is split again.\n", &[2]),
        ("The rest is left for H1b.\n", &[1]),
        ("M5d2 takes the rest of it.\n", &[1]),
        ("M4 is split in four.\n", &[1]),
        ("The rest waits for\nM5's exit gate.\n", &[2]),
        ("It lands in milestone M7.\n", &[1]),
        ("The work takes step M3 next.\n", &[1]),
        ("The budget's model is deferred (M9).\n", &[1]),
        (
            "It differs from spec §9.3, where it is unsupported.\n",
            &[1],
        ),
        ("- **Credit** (§12.5).\n", &[1]),
        (
            "The lattice differs from spec §8.2: `Int64 ∨ Float64` is `Json`.\n",
            &[1],
        ),
    ];
    for (text, lines) in cases {
        assert_eq!(flagged(text), lines.to_vec(), "{text:?}");
    }
}

#[test]
fn a_record_s_findings_follow_its_lines_whatever_their_kind() {
    assert_eq!(
        flagged("M4c is split.\nThis ADR amends both.\nIt differs from §9.3.\n"),
        vec![1, 2, 3]
    );
}

#[test]
fn a_record_stating_its_decision_passes() {
    for text in [
        "A commit removes what it supersedes.\n",
        "A row of its key supersedes the one before it.\n",
        "A plan made for a view already superseded is used but not cached.\n",
        "- A table replaced whole, by a rule\n  (ADR 0049). It holds.\n",
        "  (ADR 0045): the landed key answers its commit.\n",
        "A stream is refused\n(ADR 0029, `change_read_unreplayable`).\n",
        "\n\n(ADR 0021).\n",
        "HTTP/2 frames are 1 MiB at most, and h2's server waits for the preface.\n",
        "Both ends prefer the X25519MLKEM768 key exchange.\n",
        "STYLE.md § Concurrency holds the rule for locks.\n",
        "The tests run against the H2 database.\n",
        "It builds on an Apple M1 laptop, and an M2 runs it as fast.\n",
    ] {
        assert_eq!(flagged(text), Vec::<usize>::new(), "{text:?}");
    }
}

#[test]
fn a_tree_without_records_has_none_to_check() {
    let root = tempfile::tempdir().unwrap();
    assert!(check(root.path()).unwrap().is_empty());
}

#[test]
fn only_markdown_files_are_records() {
    let root = tempfile::tempdir().unwrap();
    record(root.path(), "notes.txt", "Amended yesterday.\n");
    assert!(check(root.path()).unwrap().is_empty());
}
