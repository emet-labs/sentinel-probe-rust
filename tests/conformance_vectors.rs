//! Executes the shared `spec_match`, `int128` and `otlp_signal` suites (manifest-v1.json).
//! The `enforcement_gate` and `decision_wait` suites belong to blocking enforcement, which
//! the Rust Probe SDK does not implement (see the README, "Non-goals").

mod common;

use sentinel_probe_sdk::model::{
    EventMatch, ProducerEvent, SourceActivityState, SpecificationFilter, VerdictOutcome,
};
use sentinel_probe_sdk::probe::DecisionAction;
use sentinel_probe_sdk::{
    decode_completeness, decode_inbound_logs, decode_trace_export, encode_completeness, from_i128,
    selects, to_i128,
};

#[test]
fn spec_match_vectors() {
    let doc = common::suite("spec_match");
    assert_eq!(doc["format_version"], "1.0.0");
    let mut executed = Vec::new();
    for case in doc["cases"].as_array().unwrap() {
        let filter = &case["specification_filter"];
        let spec = SpecificationFilter {
            event_match: filter["event_match"].as_object().map(|m| EventMatch {
                event_kinds: m["event_kinds"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|k| k.as_str().unwrap().to_owned())
                    .collect(),
                ..EventMatch::default()
            }),
            ..SpecificationFilter::default()
        };
        let event = ProducerEvent {
            kind: case["producer_event"]["kind"].as_str().unwrap().to_owned(),
            ..ProducerEvent::default()
        };
        assert_eq!(
            selects(&spec, &event),
            case["expected"].as_bool().unwrap(),
            "{}",
            case["id"]
        );
        executed.push(case["id"].as_str().unwrap().to_owned());
    }
    common::write_report("spec_match", "vectors", "1.0.0", &executed);
}

#[test]
fn int128_vectors() {
    let doc = common::suite("int128");
    let mut executed = Vec::new();
    for case in doc["cases"].as_array().unwrap() {
        let value: i128 = case["value"].as_str().unwrap().parse().unwrap();
        let wire = from_i128(value);
        assert_eq!(
            wire.high.to_string(),
            case["high"].as_str().unwrap(),
            "{}",
            case["id"]
        );
        assert_eq!(
            wire.low.to_string(),
            case["low"].as_str().unwrap(),
            "{}",
            case["id"]
        );
        assert_eq!(to_i128(&wire), value, "{}", case["id"]);
        executed.push(case["id"].as_str().unwrap().to_owned());
    }
    common::write_report(
        "int128",
        "vectors",
        doc["format_version"].as_str().unwrap(),
        &executed,
    );
}

fn golden(path: &str) -> Vec<u8> {
    let relative = path.strip_prefix("../otlp/").expect("otlp golden path");
    std::fs::read(common::testdata().join("otlp").join(relative)).unwrap()
}

#[test]
fn otlp_signal_vectors() {
    let doc = common::suite("otlp_signal");
    assert_eq!(doc["format_version"], "1.6.0");
    let mut executed = Vec::new();
    for case in doc["cases"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        let body = golden(case["path"].as_str().unwrap());
        match case["signal"].as_str().unwrap() {
            "trace" => {
                let decoded = decode_trace_export(&body);
                if case["reject"].as_bool() == Some(true) {
                    assert!(decoded.is_err(), "{id}: golden reject was accepted");
                    executed.push(id.to_owned());
                    continue;
                }
                let events = decoded.unwrap_or_else(|e| panic!("{id}: {e}"));
                let want = case["events"].as_array().unwrap();
                assert_eq!(events.len(), want.len(), "{id}");
                for (event, want) in events.iter().zip(want) {
                    assert_eq!(event.id, want["id"].as_str().unwrap(), "{id}");
                    assert_eq!(event.kind, want["kind"].as_str().unwrap(), "{id}");
                    assert_eq!(
                        event.sequence_epoch,
                        common::uint(&want["sequence_epoch"]),
                        "{id}"
                    );
                    assert_eq!(
                        event.sequence_number,
                        common::uint(&want["sequence_number"]),
                        "{id}"
                    );
                    let preds: Vec<&str> = want["predecessors"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|p| p.as_str().unwrap())
                        .collect();
                    assert_eq!(event.predecessors, preds, "{id}");
                }
            }
            "completeness" => assert_completeness(id, &body, &case["completeness"]),
            "verdict" => {
                let inbound = decode_inbound_logs(&body).unwrap();
                assert_eq!(inbound.verdicts.len(), 1, "{id}");
                let want = &case["verdict"];
                assert_eq!(inbound.verdicts[0].id, want["id"].as_str().unwrap());
                let token = match VerdictOutcome::try_from(inbound.verdicts[0].outcome) {
                    Ok(VerdictOutcome::Satisfy) => "satisfy",
                    Ok(VerdictOutcome::Violate) => "violate",
                    Ok(VerdictOutcome::Inconclusive) => "inconclusive",
                    _ => "",
                };
                assert_eq!(token, want["outcome"].as_str().unwrap(), "{id}");
            }
            "event_filter" => {
                let inbound = decode_inbound_logs(&body).unwrap();
                assert_eq!(inbound.filters.len(), 1, "{id}");
                let want = &case["event_filter"];
                assert_eq!(
                    inbound.filters[0].epoch,
                    Some(common::uint(&want["epoch"])),
                    "{id}"
                );
                let ids: Vec<&str> = inbound.filters[0]
                    .specifications
                    .iter()
                    .map(|s| s.specification_id.as_str())
                    .collect();
                let want_ids: Vec<&str> = want["specification_ids"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|s| s.as_str().unwrap())
                    .collect();
                assert_eq!(ids, want_ids, "{id}");
            }
            "decide_response" => assert_decision(id, &body, case),
            other => panic!("unknown signal {other}"),
        }
        executed.push(id.to_owned());
    }
    common::write_report("otlp_signal", "vectors", "1.6.0", &executed);
}

/// A rejected row must be refused (#489); any other row must decode to its request id, aggregate
/// action and per-Specification records.
fn assert_decision(id: &str, body: &[u8], case: &serde_json::Value) {
    if case["reject"].as_bool() == Some(true) {
        // An unspecified action rejects the whole export.
        let refusal =
            decode_inbound_logs(body).expect_err(&format!("{id}: golden reject was accepted"));
        assert_eq!(refusal.code, "unspecified-action", "{id}");
        return;
    }
    let inbound = decode_inbound_logs(body).unwrap();
    assert_eq!(inbound.decisions.len(), 1, "{id}");
    let want = &case["decide_response"];
    let decision = &inbound.decisions[0];
    assert_eq!(
        decision.request_id,
        want["request_id"].as_str().unwrap(),
        "{id}"
    );
    assert_eq!(
        action_token(decision.action),
        want["action"].as_str().unwrap(),
        "{id}"
    );
    let got: Vec<(&str, &str)> = decision
        .specifications
        .iter()
        .map(|s| (s.specification_id.as_str(), action_token(s.action)))
        .collect();
    let wanted: Vec<(&str, &str)> = want["specifications"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| (s["id"].as_str().unwrap(), s["action"].as_str().unwrap()))
        .collect();
    assert_eq!(got, wanted, "{id}");
}

fn action_token(action: i32) -> &'static str {
    match DecisionAction::try_from(action) {
        Ok(DecisionAction::Permit) => "permit",
        Ok(DecisionAction::Deny) => "deny",
        Ok(DecisionAction::Defer) => "defer",
        Ok(DecisionAction::Unspecified) => "unspecified",
        Err(_) => "",
    }
}

fn assert_completeness(id: &str, body: &[u8], want: &serde_json::Value) {
    let (handle, signal) = decode_completeness(body).unwrap_or_else(|e| panic!("{id}: {e}"));
    assert_eq!(handle, want["source_handle"].as_str().unwrap(), "{id}");
    assert_eq!(
        signal.sequence_epoch,
        common::uint(&want["sequence_epoch"]),
        "{id}"
    );
    assert_eq!(
        signal.last_emitted,
        Some(common::uint(&want["last_emitted"])),
        "{id}"
    );
    assert_eq!(
        signal.complete_through,
        Some(common::uint(&want["complete_through"])),
        "{id}"
    );
    assert_eq!(
        signal.acknowledged_filter_epoch,
        Some(common::uint(&want["acknowledged_filter_epoch"])),
        "{id}"
    );
    let when = signal.producer_reported_at.as_ref().unwrap();
    assert_eq!(
        when.clock_domain_id,
        want["clock_domain_id"].as_str().unwrap(),
        "{id}"
    );
    assert_eq!(
        to_i128(when.nanoseconds.as_ref().unwrap()).to_string(),
        want["occurrence_ns"].as_str().unwrap(),
        "{id}"
    );
    assert_eq!(
        when.uncertainty_nanoseconds.to_string(),
        want["uncertainty_nanoseconds"].as_str().unwrap(),
        "{id}"
    );
    let activity = match SourceActivityState::try_from(signal.activity) {
        Ok(SourceActivityState::Active) => "active",
        Ok(SourceActivityState::IntentionallyIdle) => "idle",
        _ => "",
    };
    assert_eq!(activity, want["activity"].as_str().unwrap(), "{id}");
    // A key the case omits must be absent from the wire (the legacy encoding).
    let optional_uint = |key: &str| want.get(key).map(common::uint);
    assert_eq!(
        signal.predecessor_epoch,
        optional_uint("predecessor_epoch"),
        "{id}"
    );
    assert_eq!(signal.attempted, optional_uint("attempted"), "{id}");
    assert_eq!(
        signal.superseded,
        want.get("superseded").map(|v| v.as_bool().unwrap()),
        "{id}"
    );
    assert_eq!(
        signal
            .sealed_at
            .as_ref()
            .map(|t| to_i128(t.nanoseconds.as_ref().unwrap()).to_string()),
        want.get("sealed_at_ns")
            .map(|v| v.as_str().unwrap().to_owned()),
        "{id}"
    );
    // The encoder this SDK ships must reproduce the golden byte for byte.
    assert_eq!(
        encode_completeness(&signal, &handle).unwrap(),
        body,
        "{id}: encoder"
    );
}
