//! A host's kills: they reach the connectors that host spawned, and no other host's.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use nurt::{Connector, Host, Kills, Pipeline, Side, Stream};
use nurt_connector_reference::MemoryDestination;
use parking_lot::Mutex;

use crate::support::{example, within};

/// A host spawning the told connector, trusted, from `dir`, its connectors killed by `kills`;
/// and the process ids of those it spawned.
fn spawning(dir: &Path, kills: &Kills) -> (Host, Arc<Mutex<Vec<u32>>>) {
    let spawned = Arc::new(Mutex::new(Vec::new()));
    let told = Arc::clone(&spawned);
    let host = Host::new()
        .trust_binaries()
        .connectors(dir)
        .destination::<MemoryDestination>()
        .kills(kills)
        .on_spawn(move |id| told.lock().push(id));
    (host, spawned)
}

/// Pipeline `name` built on `host`, which holds the told connector it spawned as its source.
async fn built(host: &Host, name: &str) -> Pipeline {
    let source = Side::new(Connector::new("test.told"));
    let destination =
        Side::new(Connector::new("sh.nurt.memory")).config(serde_json::json!({ "store": name }));
    let building = Pipeline::builder(name, source, destination)
        .stream(Stream::new("limits"))
        .build(host);
    within(building).await.expect("built")
}

/// The connectors this process spawned and has not seen end, once none of `killed` is among
/// them.
async fn without(killed: &[u32]) -> Vec<u32> {
    within(async {
        loop {
            let living = nurt_host::spawned();
            if killed.iter().all(|id| !living.contains(id)) {
                return living;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_kill_reaches_the_connectors_its_host_spawned_and_no_other_hosts() {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("nurt-connector-told");
    std::fs::copy(example("told_connector"), copy).expect("the connector is copied");
    let (killing, sparing) = (Kills::new(), Kills::new());
    let (killed_host, killed) = spawning(dir.path(), &killing);
    let (spared_host, spared) = spawning(dir.path(), &sparing);
    let _killed = built(&killed_host, "kills-killed").await;
    let _spared = built(&spared_host, "kills-spared").await;
    let (killed, spared) = (killed.lock().clone(), spared.lock().clone());
    assert!(!killed.is_empty(), "the killed host spawned its source");
    assert!(!spared.is_empty(), "the spared host spawned its source");
    let runs = |living: &[u32]| spared.iter().all(|id| living.contains(id));
    assert!(runs(&nurt_host::spawned()), "the spared host's source runs");
    killing.kill();
    let living = without(&killed).await;
    assert!(runs(&living), "{spared:?} runs on, among {living:?}");
    assert_eq!(killing.count(), 1);
    assert_eq!(sparing.landed(), 0);
}
