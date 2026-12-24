//! Integrity checks for the reviewed matrix. No wire decoder is involved.

use std::collections::BTreeSet;
use std::path::Path;

const INVENTORY: &str = include_str!("../docs/baseline/operations.csv");

// Only the first two columns are fixed unquoted identifiers. The baseline
// verifier reads the remaining columns with a CSV reader.
fn cases() -> impl Iterator<Item = (&'static str, &'static str)> {
    INVENTORY.lines().skip(1).map(|line| {
        let mut fields = line.splitn(3, ',');
        (fields.next().unwrap(), fields.next().unwrap())
    })
}

#[test]
fn ordinary_api_matrix_is_complete_and_unique() {
    let mut expected = BTreeSet::from([("poll", "REST")]);
    for operation in [
        "info",
        "ping",
        "create",
        "claim",
        "keepalive",
        "destroy",
        "attach",
        "detach",
        "hangup",
        "message",
        "message-sync",
        "message-error",
        "trickle",
        "trickle-batch",
        "trickle-complete",
        "events",
    ] {
        for transport in ["REST", "WebSocket"] {
            expected.insert((operation, transport));
        }
    }
    for case in cases() {
        assert!(expected.remove(&case), "unexpected or repeated {case:?}");
    }
    assert!(expected.is_empty(), "missing cases: {expected:?}");
}

#[test]
fn fixture_set_matches_inventory() {
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/baseline/fixtures/v1");
    let files: BTreeSet<_> = directory
        .read_dir()
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    let listed = cases()
        .map(|(name, _)| directory.join(format!("{name}.json")))
        .collect();
    assert_eq!(files, listed);
}
