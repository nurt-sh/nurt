use super::{Violation, binaries, surfaces};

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
    assert_eq!(surfaces("nurt-connector-reference", ALONE), []);
    assert_eq!(surfaces("nurt-connector-reference", ""), []);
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
        surfaces("nurt-connector-reference", unified),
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
    let ships = ["nurt-connector-files", "nurt-connector-sqlite"];
    let built = |names: &[&str]| -> Vec<String> { names.iter().map(|n| (*n).to_owned()).collect() };
    assert_eq!(binaries("reference", &ships, &built(&ships)), []);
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
