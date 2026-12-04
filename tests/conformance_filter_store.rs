//! Executes the shared `filter_store` suite (manifest-v1.json) through the production
//! `FilterStore`.

mod common;

use sentinel_probe_sdk::model::{EventFilter, SpecificationFilter};
use sentinel_probe_sdk::FilterStore;

fn epoch(value: &serde_json::Value) -> Option<u64> {
    value.as_str().map(|s| s.parse().expect("decimal u64"))
}

fn build(fixture: &serde_json::Value) -> EventFilter {
    EventFilter {
        epoch: epoch(&fixture["epoch"]),
        specifications: vec![SpecificationFilter {
            specification_id: fixture["label"].as_str().unwrap().to_owned(),
            ..SpecificationFilter::default()
        }],
        ..EventFilter::default()
    }
}

#[test]
fn filter_store_vectors_replay_the_production_store() {
    let doc = common::suite("filter_store");
    assert_eq!(doc["format_version"], "1.2.0");
    let cases = doc["cases"].as_array().unwrap();
    assert!(!cases.is_empty());
    let mut executed = Vec::new();
    for case in cases {
        let store = FilterStore::new(case["initial"].as_object().map(|_| build(&case["initial"])));
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            let at = format!("{} step {index}", case["id"]);
            match step["op"].as_str().unwrap() {
                "should_refresh" => {
                    assert_eq!(
                        store.should_refresh(epoch(&step["epoch"])),
                        step["expected"].as_bool().unwrap(),
                        "{at}"
                    );
                }
                "set" => {
                    let expected = &step["expected"];
                    let before = store.get();
                    let applied = store.set(build(&step["filter"]));
                    if let Some(want) = expected.get("applied") {
                        assert_eq!(applied, want.as_bool().unwrap(), "{at}");
                        if !applied {
                            // A refused push keeps the very same held Filter.
                            assert!(
                                std::sync::Arc::ptr_eq(&before.unwrap(), &store.get().unwrap()),
                                "{at}"
                            );
                        }
                    }
                    let held = store.get().expect("a filter is held");
                    let labels: Vec<&str> = held
                        .specifications
                        .iter()
                        .map(|s| s.specification_id.as_str())
                        .collect();
                    assert_eq!(
                        labels,
                        [expected["held"]["label"].as_str().unwrap()],
                        "{at}"
                    );
                    assert_eq!(held.epoch, epoch(&expected["held"]["epoch"]), "{at}");
                    assert_eq!(store.epoch(), epoch(&expected["held"]["epoch"]), "{at}");
                }
                other => panic!("unknown op {other}"),
            }
        }
        executed.push(case["id"].as_str().unwrap().to_owned());
    }
    common::write_report("filter_store", "vectors", "1.2.0", &executed);
}
