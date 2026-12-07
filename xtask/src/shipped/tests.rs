use super::{Listed, Violation, binaries, shipping, surfaces, with_engines};

const ALONE: &str = "\
nurt-connector-reference v0.0.0 (/repo/crates/nurt-connector-reference)|
nurt-connector v0.0.0 (/repo/crates/nurt-connector)|default,macros,serve,sqlgen,wire
nurt-wire v0.0.0 (/repo/crates/nurt-wire)|serve,tls
serde v1.0.229|default,derive,std
";

fn surface(of: &str, feature: &str) -> Violation {
    Violation::Surface {
        package: "nurt-connector-reference".to_owned(),
        of: of.to_owned(),
        feature: feature.to_owned(),
    }
}

#[test]
fn a_build_alone_with_no_test_or_certification_feature_passes() {
    let engines = with_engines(Vec::new());
    assert_eq!(surfaces("nurt-connector-reference", ALONE, &engines), []);
    assert_eq!(surfaces("nurt-connector-reference", "", &engines), []);
}

#[test]
fn each_surface_a_build_turns_on_is_reported_once() {
    let unified = "\
nurt-connector-reference v0.0.0 (/repo)|certify,test-connectors
nurt-connector v0.0.0 (/repo)|certify,default,serve,testing
nurt-connector v0.0.0 (/repo)|certify,default,serve,strategy,testing
nurt-engine v0.0.0 (/repo)|failpoints
certify v1.0.0|certify,testing
no features line
";
    assert_eq!(
        surfaces(
            "nurt-connector-reference",
            unified,
            &with_engines(Vec::new())
        ),
        [
            surface("nurt-connector", "certify"),
            surface("nurt-connector", "strategy"),
            surface("nurt-connector", "testing"),
            surface("nurt-connector-reference", "certify"),
            surface("nurt-connector-reference", "test-connectors"),
            surface("nurt-engine", "failpoints"),
        ]
    );
}

#[test]
fn the_binaries_built_unasked_are_those_shipped_and_no_other() {
    let built = |names: &[&str]| -> Vec<String> { names.iter().map(|n| (*n).to_owned()).collect() };
    let ships = built(&["nurt-connector-files", "nurt-connector-sqlite"]);
    assert_eq!(binaries("reference", &ships, &ships), []);
    let extra = built(&[
        "nurt-connector-files",
        "nurt-connector-memory",
        "nurt-connector-sqlite",
    ]);
    assert_eq!(
        binaries("reference", &ships, &extra),
        [Violation::Binary {
            package: "reference".to_owned(),
            binary: "nurt-connector-memory".to_owned(),
        }]
    );
    assert_eq!(
        binaries("reference", &ships, &built(&["nurt-connector-files"])),
        [Violation::Missing {
            package: "reference".to_owned(),
            binary: "nurt-connector-sqlite".to_owned(),
        }]
    );
}

fn listed(text: &str) -> Listed {
    text.parse().expect("a package and its names")
}

#[test]
fn a_package_and_its_names_are_written_package_equals_names() {
    let names = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
    assert_eq!(
        listed("nurt-connector-postgres=nurt-connector-postgres"),
        Listed {
            package: "nurt-connector-postgres".to_owned(),
            names: names(&["nurt-connector-postgres"]),
        }
    );
    assert_eq!(listed("p=a,b").names, names(&["a", "b"]));
    for refused in ["", "p", "=a", "p=", "p=a,,b", "p=a,"] {
        assert!(refused.parse::<Listed>().is_err(), "{refused:?}");
    }
}

#[test]
fn this_repository_ships_its_own_packages_and_another_names_its_own() {
    let own = shipping(true, Vec::new()).expect("this repository's packages");
    assert_eq!(
        own,
        [listed(
            "nurt-connector-reference=nurt-connector-files,nurt-connector-sqlite"
        )]
    );
    assert!(
        shipping(false, Vec::new()).is_err(),
        "another names its own"
    );
    let named = vec![listed("nurt-connector-postgres=nurt-connector-postgres")];
    assert_eq!(shipping(false, named.clone()).expect("named"), named);
    assert_eq!(shipping(true, named.clone()).expect("named"), named);
}

#[test]
fn the_surfaces_another_repository_adds_are_checked_beside_the_engines() {
    let tree = "\
nurt-connector-postgres v0.1.0 (/repo/crates/nurt-connector-postgres)|certify,default
nurt-connector v0.0.0 (/engine/crates/nurt-connector)|default,serve,testing
";
    let package = "nurt-connector-postgres";
    let found = |of: &str, feature: &str| Violation::Surface {
        package: package.to_owned(),
        of: of.to_owned(),
        feature: feature.to_owned(),
    };
    let engines = with_engines(Vec::new());
    assert_eq!(
        surfaces(package, tree, &engines),
        [found("nurt-connector", "testing")]
    );
    let added = with_engines(vec![listed("nurt-connector-postgres=certify,panicking")]);
    assert_eq!(
        surfaces(package, tree, &added),
        [
            found("nurt-connector", "testing"),
            found("nurt-connector-postgres", "certify"),
        ]
    );
    // A surface given for one of the engine's packages adds to what the engine lists.
    let widened = with_engines(vec![listed("nurt-connector=serve")]);
    assert_eq!(
        surfaces(package, tree, &widened),
        [
            found("nurt-connector", "serve"),
            found("nurt-connector", "testing")
        ]
    );
}
