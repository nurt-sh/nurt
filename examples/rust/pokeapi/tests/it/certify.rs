//! Certification in process: the source clauses that apply pass, and the rest do not apply.

use nurt_connector::testing::{Inapplicable, Outcome, certify_source};
use serde_json::json;

use crate::server::Api;

#[tokio::test]
async fn the_source_passes_every_clause_that_applies_to_it() {
    let api = Api::serve(60);
    let config = json!({ "base_url": api.url, "page_size": 7, "limit": 40 });
    let report = certify_source::<pokeapi::PokeApi>(config).await;
    report.assert_passed();
    let passed = report.ids(|outcome| *outcome == Outcome::Passed);
    assert_eq!(
        passed,
        ["S-CHECK", "S-DISCOVER", "S-PLAN", "S-RESUME", "S-STOP"]
    );
    // Its one partition never ends, it checkpoints only after a page, and it keeps no position
    // outside the engine.
    let inapplicable = [
        ("S-PARTITION", Inapplicable::Unbounded),
        ("S-BARRIER", Inapplicable::NoStreamOnDemand),
        ("S-ACK", Inapplicable::NoAcknowledgedPositions),
    ];
    for (clause, reason) in inapplicable {
        let outcome = Outcome::Inapplicable(reason);
        assert_eq!(report.outcome(clause), Some(&outcome), "{report}");
    }
}
