//! Executes the shared `sequence_completeness` suite (manifest-v1.json) through the real
//! `SequenceAllocator`, `CompletenessHeartbeat` and the partial-success reader.

mod common;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message;
use sentinel_probe_sdk::model::{ProducerCompletenessSignal, SourceActivityState};
use sentinel_probe_sdk::{
    partial_success, to_i128, CompletenessHeartbeat, DeclarationSource, HeartbeatConfig,
    SequenceAllocator, SequenceErrorCode, SequenceOptions, Slot,
};

#[derive(Default)]
struct Script {
    outcomes: VecDeque<String>,
    sent: Vec<ProducerCompletenessSignal>,
    errors: Vec<String>,
    filter: Option<u64>,
}

struct World {
    clock: Arc<AtomicI64>,
    script: Arc<Mutex<Script>>,
    sequence: Arc<SequenceAllocator>,
    heartbeat: CompletenessHeartbeat,
    previous: Option<ProducerCompletenessSignal>,
}

fn opt(value: &serde_json::Value) -> Option<u64> {
    value.as_str().map(|s| s.parse().expect("decimal u64"))
}

fn set_clock(clock: &AtomicI64, ms: &serde_json::Value) {
    clock.store(
        i64::try_from(opt(ms).unwrap()).unwrap() * 1_000_000,
        Ordering::SeqCst,
    );
}

fn new_sequence(
    clock: &Arc<AtomicI64>,
    epoch: Option<u64>,
    previous: Option<u64>,
) -> Result<Arc<SequenceAllocator>, sentinel_probe_sdk::SequenceError> {
    let now = Arc::clone(clock);
    SequenceAllocator::new(SequenceOptions {
        now: Some(Arc::new(move || now.load(Ordering::SeqCst))),
        epoch,
        previous_epoch: previous,
    })
    .map(Arc::new)
}

fn new_heartbeat(
    clock: &Arc<AtomicI64>,
    script: &Arc<Mutex<Script>>,
    sequence: &Arc<SequenceAllocator>,
) -> CompletenessHeartbeat {
    let (send_script, filter_script, error_script) =
        (Arc::clone(script), Arc::clone(script), Arc::clone(script));
    let now = Arc::clone(clock);
    let source: Arc<dyn DeclarationSource> = Arc::clone(sequence) as Arc<dyn DeclarationSource>;
    CompletenessHeartbeat::start(HeartbeatConfig {
        source: Some(source),
        send: Some(Arc::new(move |signal| {
            let mut s = send_script.lock().unwrap();
            let outcome = s
                .outcomes
                .pop_front()
                .unwrap_or_else(|| "unscripted".to_owned());
            s.sent.push(signal.clone());
            if outcome == "accepted" {
                Ok(())
            } else {
                Err("not accepted".to_owned())
            }
        })),
        filter_epoch: Some(Arc::new(move || filter_script.lock().unwrap().filter)),
        now: Some(Arc::new(move || now.load(Ordering::SeqCst))),
        manual: true,
        on_error: Some(Arc::new(move |e| {
            error_script
                .lock()
                .unwrap()
                .errors
                .push(e.code.as_str().to_owned());
        })),
        ..HeartbeatConfig::default()
    })
    .unwrap()
}

fn slot(step: &serde_json::Value) -> Slot {
    Slot {
        epoch: opt(&step["epoch"]).unwrap(),
        number: opt(&step["number"]).unwrap(),
    }
}

fn start_world(start: &serde_json::Value) -> World {
    let clock = Arc::new(AtomicI64::new(0));
    set_clock(&clock, &start["clock_unix_ms"]);
    let script = Arc::new(Mutex::new(Script::default()));
    let sequence =
        new_sequence(&clock, opt(&start["epoch"]), opt(&start["previous_epoch"])).unwrap();
    let heartbeat = new_heartbeat(&clock, &script, &sequence);
    World {
        clock,
        script,
        sequence,
        heartbeat,
        previous: None,
    }
}

fn assert_signal(
    world: &mut World,
    signal: &ProducerCompletenessSignal,
    want: &serde_json::Value,
    at: &str,
) {
    // Decode the wire bytes, so presence is checked as Sentinel sees it.
    let decoded = ProducerCompletenessSignal::decode(signal.encode_to_vec().as_slice()).unwrap();
    assert_eq!(
        Some(decoded.sequence_epoch),
        opt(&want["sequence_epoch"]),
        "{at} sequence_epoch"
    );
    assert_eq!(
        decoded.last_emitted,
        opt(&want["last_emitted"]),
        "{at} last_emitted"
    );
    assert_eq!(
        decoded.complete_through,
        opt(&want["complete_through"]),
        "{at} complete_through"
    );
    assert_eq!(
        decoded.acknowledged_filter_epoch,
        opt(&want["acknowledged_filter_epoch"]),
        "{at} ack"
    );
    let activity = if want["activity"] == "active" {
        SourceActivityState::Active
    } else {
        SourceActivityState::IntentionallyIdle
    };
    assert_eq!(decoded.activity, activity as i32, "{at} activity");
    for (time, key) in [
        (&decoded.producer_reported_at, "reported_at_ns"),
        (&decoded.activity_since, "activity_since_ns"),
    ] {
        let time = time.as_ref().unwrap();
        assert_eq!(time.clock_domain_id, "unix", "{at} {key} clock domain");
        assert_eq!(time.uncertainty_nanoseconds, 0, "{at} {key} uncertainty");
        assert_eq!(
            Some(to_i128(time.nanoseconds.as_ref().unwrap())),
            opt(&want[key]).map(i128::from),
            "{at} {key}"
        );
    }
    // Epoch-chain fields (wire fields 8-11): asserted only when the vector lists them.
    // `sealed_at_ns` and `predecessor_epoch` are null when the field must be absent, and
    // `superseded` false means absent.
    if let Some(want) = want.get("attempted") {
        assert_eq!(decoded.attempted, opt(want), "{at} attempted");
    }
    if let Some(want) = want.get("predecessor_epoch") {
        assert_eq!(
            decoded.predecessor_epoch,
            opt(want),
            "{at} predecessor_epoch"
        );
    }
    if let Some(want) = want.get("sealed_at_ns") {
        let sealed = decoded.sealed_at.as_ref().map(|t| {
            assert_eq!(t.clock_domain_id, "unix", "{at} sealed_at clock domain");
            assert_eq!(t.uncertainty_nanoseconds, 0, "{at} sealed_at uncertainty");
            to_i128(t.nanoseconds.as_ref().unwrap())
        });
        assert_eq!(sealed, opt(want).map(i128::from), "{at} sealed_at");
    }
    if let Some(want) = want.get("superseded") {
        let want = want.as_bool().unwrap();
        assert_eq!(decoded.superseded, want.then_some(true), "{at} superseded");
    }
    // The signal, re-encoded with the previous signal's report nanoseconds, is
    // byte-identical to the previous signal's encoding.
    let restates = world.previous.as_ref().is_some_and(|previous| {
        let mut aligned = signal.clone();
        let earlier = previous
            .producer_reported_at
            .as_ref()
            .unwrap()
            .nanoseconds
            .clone();
        aligned.producer_reported_at.as_mut().unwrap().nanoseconds = earlier;
        aligned.encode_to_vec() == previous.encode_to_vec()
    });
    assert_eq!(
        restates,
        want["restates_previous"].as_bool().unwrap(),
        "{at} restates_previous"
    );
    world.previous = Some(signal.clone());
}

fn report(world: &mut World, step: &serde_json::Value, at: &str, shutdown: bool) {
    let sends: Vec<String> = step["send"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s.as_str().unwrap().to_owned())
        .collect();
    {
        let mut s = world.script.lock().unwrap();
        s.outcomes = sends.iter().cloned().collect();
        s.sent.clear();
        s.errors.clear();
    }
    let reports = if shutdown {
        world.heartbeat.shutdown()
    } else {
        world.heartbeat.report()
    };
    let (sent, errors, left) = {
        let s = world.script.lock().unwrap();
        (s.sent.clone(), s.errors.clone(), s.outcomes.len())
    };
    let expected = step["expect"].as_array().unwrap();
    assert_eq!(sent.len(), expected.len(), "{at}: signals sent");
    assert_eq!(left, 0, "{at}: unused send outcomes");
    assert_eq!(
        reports.iter().map(|r| r.accepted).collect::<Vec<_>>(),
        sends.iter().map(|s| s == "accepted").collect::<Vec<_>>(),
        "{at}"
    );
    for (position, (signal, want)) in sent.iter().zip(expected).enumerate() {
        assert_signal(world, signal, want, &format!("{at} signal {position}"));
    }
    let want_errors: Vec<String> = step
        .get("expect_error")
        .and_then(|e| e.as_str())
        .map(str::to_owned)
        .into_iter()
        .collect();
    let codes: Vec<String> = errors
        .iter()
        .filter(|c| *c != "not-accepted")
        .cloned()
        .collect();
    assert_eq!(codes, want_errors, "{at}: error codes");
    let refusals = errors.iter().filter(|c| *c == "not-accepted").count();
    assert_eq!(
        refusals,
        sends.iter().filter(|s| *s == "not_accepted").count(),
        "{at}: refusals"
    );
    let filtered: Vec<(u64, u64, u64)> = step["filtered"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                opt(&r["first"]).unwrap(),
                opt(&r["last"]).unwrap(),
                opt(&r["filter_epoch"]).unwrap(),
            )
        })
        .collect();
    let actual: Vec<(u64, u64, u64)> = world
        .sequence
        .declaration()
        .filtered
        .iter()
        .map(|r| (r.first, r.last, r.filter_epoch))
        .collect();
    assert_eq!(actual, filtered, "{at}: filtered");
}

fn run_step(world: &mut World, step: &serde_json::Value, at: &str) {
    match step["op"].as_str().unwrap() {
        "attempt" => world.sequence.note_attempt(),
        // The Allocate half of a hook entry an earlier `attempt` step already counted.
        "allocate_pending" => {
            let want = &step["expect"];
            assert_eq!(
                world.sequence.allocate().unwrap(),
                Slot {
                    epoch: opt(&want["epoch"]).unwrap(),
                    number: opt(&want["number"]).unwrap()
                },
                "{at}"
            );
        }
        "allocate" => {
            // The hook counts its entry first (C1), then allocates.
            world.sequence.note_attempt();
            let result = world.sequence.allocate();
            if let Some(code) = step["expect_error"].as_str() {
                assert_eq!(result.unwrap_err().code.as_str(), code, "{at}");
            } else {
                let want = &step["expect"];
                assert_eq!(
                    result.unwrap(),
                    Slot {
                        epoch: opt(&want["epoch"]).unwrap(),
                        number: opt(&want["number"]).unwrap()
                    },
                    "{at}"
                );
            }
        }
        "export_ok" => world.sequence.mark_exported(slot(step)),
        "export_fail" => world.sequence.mark_failed(slot(step)),
        "filter_drop" => world
            .sequence
            .mark_filtered(slot(step), opt(&step["filter_epoch"]).unwrap()),
        "set_filter_epoch" => world.script.lock().unwrap().filter = opt(&step["epoch"]),
        "clock" => set_clock(&world.clock, &step["unix_ms"]),
        "idle" => world.heartbeat.declare_idle(),
        "active" => world.heartbeat.declare_active(),
        "tick" => report(world, step, at, false),
        "shutdown" => report(world, step, at, true),
        "restart" => {
            set_clock(&world.clock, &step["clock_unix_ms"]);
            let previous = if step["previous_epoch"] == "inherit" {
                Some(world.sequence.epoch())
            } else {
                opt(&step["previous_epoch"])
            };
            match (
                new_sequence(&world.clock, opt(&step["epoch"]), previous),
                step["expect_error"].as_str(),
            ) {
                (Err(error), Some(code)) => assert_eq!(error.code.as_str(), code, "{at}"),
                (Ok(sequence), None) => {
                    world.heartbeat.stop();
                    world.heartbeat = new_heartbeat(&world.clock, &world.script, &sequence);
                    world.sequence = sequence;
                }
                (other, expected) => panic!(
                    "{at}: restart gave {:?}, expected error {expected:?}",
                    other.map(|_| ())
                ),
            }
        }
        other => panic!("{at}: unknown op {other}"),
    }
}

#[test]
fn sequence_completeness_scenarios_drive_the_allocator_and_the_heartbeat() {
    let doc = common::suite("sequence_completeness");
    assert_eq!(doc["format_version"], "1.3.0");
    let cases = doc["cases"].as_array().unwrap();
    let mut ids: Vec<&str> = cases.iter().map(|c| c["id"].as_str().unwrap()).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), cases.len(), "case ids are unique");
    let scenarios: Vec<_> = cases.iter().filter(|c| c.get("steps").is_some()).collect();
    assert!(!scenarios.is_empty());
    let mut executed = Vec::new();
    for case in scenarios {
        let mut world = start_world(&case["start"]);
        for (index, step) in case["steps"].as_array().unwrap().iter().enumerate() {
            run_step(
                &mut world,
                step,
                &format!("{} step {index} {}", case["id"], step["op"]),
            );
        }
        executed.push(case["id"].as_str().unwrap().to_owned());
    }
    common::write_report("sequence_completeness", "scenarios", "1.3.0", &executed);
}

#[test]
fn sequence_completeness_partial_success_cases_decode_rejected_spans() {
    let doc = common::suite("sequence_completeness");
    let responses: Vec<_> = doc["cases"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c.get("response_hex").is_some())
        .collect();
    assert!(!responses.is_empty());
    let mut executed = Vec::new();
    for case in responses {
        let hex = case["response_hex"].as_str().unwrap();
        let body: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let result = partial_success(&body);
        if case["undecodable"].as_bool() == Some(true) {
            assert!(result.is_err(), "{}", case["id"]);
        } else {
            let rejected = result
                .unwrap_or_else(|e| panic!("{}: {e}", case["id"]))
                .rejected_spans;
            assert_eq!(
                rejected.to_string(),
                case["rejected_spans"].as_str().unwrap(),
                "{}",
                case["id"]
            );
        }
        executed.push(case["id"].as_str().unwrap().to_owned());
    }
    assert_eq!(SequenceErrorCode::Overflow.as_str(), "sequence-overflow");
    common::write_report(
        "sequence_completeness",
        "partial-success",
        "1.3.0",
        &executed,
    );
}
