use super::{Edge, Violation, absent, check};

fn edge(from: &str, to: &str, dev: bool) -> Edge {
    Edge {
        from: from.to_owned(),
        to: to.to_owned(),
        dev,
    }
}

fn crates(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

#[test]
fn allowed_edges_pass() {
    let edges = [
        edge("nurt-sim", "nurt-engine", false),
        edge("nurt-engine", "nurt-connector", false),
        edge("nurt-host", "nurt-connector-reference", true),
    ];
    let names = crates(&[
        "nurt-engine",
        "nurt-sim",
        "nurt-connector",
        "nurt-host",
        "nurt-connector-reference",
    ]);
    assert_eq!(check(&names, &edges), Vec::new());
}

#[test]
fn forbidden_edges_are_reported() {
    let cases = [
        edge("nurt-engine", "nurt-host", false),
        edge("nurt-connector", "nurt-engine", false),
        edge("nurt-sim", "xtask", true),
        edge("nurt-engine", "nurt-sim", true),
    ];
    for case in cases {
        let names = crates(&[&case.from, &case.to]);
        assert_eq!(
            check(&names, std::slice::from_ref(&case)),
            vec![Violation::Forbidden(case)]
        );
    }
}

#[test]
fn a_crate_missing_from_the_rules_is_reported() {
    let names = crates(&["nurt-engine", "nurt-new"]);
    assert_eq!(
        check(&names, &[]),
        vec![Violation::Unlisted("nurt-new".to_owned())]
    );
}

#[test]
fn a_crate_the_rules_name_that_the_workspace_lacks_is_reported() {
    let rules: &[(&str, &[&str])] = &[
        ("nurt-a", &["nurt-b"]),
        ("nurt-b", &[]),
        ("nurt-c", &["nurt-gone"]),
    ];
    let leaves = ["nurt-a", "nurt-leaf"];
    let every = crates(&["nurt-a", "nurt-b", "nurt-c", "nurt-gone", "nurt-leaf"]);
    assert_eq!(absent(&every, rules, &leaves), Vec::<&str>::new());
    let lacking = crates(&["nurt-a", "nurt-b", "nurt-c"]);
    assert_eq!(absent(&lacking, rules, &leaves), ["nurt-gone", "nurt-leaf"]);
}

// The audited crate's functions are sound only as their callers use them: the connector crate
// adopts a host's socket, the host crate spawns with no inherited descriptor, and no other
// crate may reach either, in its tests either.
#[test]
fn only_the_connector_and_host_crates_use_the_audited_crate() {
    let names = crates(&["nurt-adopt", "nurt-connector", "nurt-host", "nurt-engine"]);
    let allowed = [
        edge("nurt-connector", "nurt-adopt", false),
        edge("nurt-host", "nurt-adopt", false),
    ];
    assert_eq!(check(&names, &allowed), Vec::new());
    for case in [
        edge("nurt-engine", "nurt-adopt", false),
        edge("nurt-host", "nurt-adopt", true),
        edge("nurt-connector", "nurt-adopt", true),
    ] {
        assert_eq!(
            check(&names, std::slice::from_ref(&case)),
            vec![Violation::Forbidden(case)]
        );
    }
}

#[test]
fn the_python_extension_uses_the_facade_the_sdk_and_certification_and_nothing_uses_it() {
    let crates = crates(&[
        "nurt",
        "nurt-certify",
        "nurt-connector",
        "nurt-engine",
        "nurt-host",
        "nurt-python",
    ]);
    for allowed in [
        edge("nurt-python", "nurt", false),
        edge("nurt-python", "nurt-certify", false),
        edge("nurt-python", "nurt-connector", false),
        edge("nurt-python", "nurt-engine", true),
    ] {
        let forbidden = check(&crates, std::slice::from_ref(&allowed));
        assert!(
            !forbidden.contains(&Violation::Forbidden(allowed.clone())),
            "{allowed:?}"
        );
    }
    for refused in [
        edge("nurt-python", "nurt-engine", false),
        edge("nurt-python", "nurt-host", false),
        edge("nurt-connector", "nurt-python", false),
        edge("nurt-certify", "nurt-python", true),
    ] {
        let found = check(&crates, std::slice::from_ref(&refused));
        assert!(
            found.contains(&Violation::Forbidden(refused.clone())),
            "{refused:?}"
        );
    }
}

#[test]
fn nurt_sql_builds_on_the_engine_and_nothing_below_it_uses_it_even_in_tests() {
    let names = crates(&[
        "nurt-sql",
        "nurt-engine",
        "nurt-connector",
        "nurt-host",
        "nurt-wire",
        "nurt-certify",
    ]);
    let allowed = [
        edge("nurt-sql", "nurt-engine", false),
        edge("nurt-sql", "nurt-connector", false),
        edge("nurt-sql", "nurt-certify", true),
    ];
    assert_eq!(check(&names, &allowed), Vec::new());
    for from in ["nurt-engine", "nurt-connector", "nurt-host", "nurt-wire"] {
        for dev in [false, true] {
            let case = edge(from, "nurt-sql", dev);
            assert_eq!(
                check(&names, std::slice::from_ref(&case)),
                vec![Violation::Forbidden(case)]
            );
        }
    }
}
