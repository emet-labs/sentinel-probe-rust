//! The shared retry policy and the duplicate-Event-id policy, through the production exporter
//! over a scripted transport. Sleeps and jitter are injected: no wall clock.

mod common;

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use common::{partial_success_body, rig, Reply1, Script};
use sentinel_probe_sdk::{
    DeclarationSource, ExportErrorKind, ExporterOptions, RetryPolicy, Transport, TransportResponse,
};

const FLUSH: Duration = Duration::from_secs(10);

fn options() -> ExporterOptions {
    ExporterOptions::default()
}

fn ms(values: &[u64]) -> Vec<Duration> {
    values.iter().map(|v| Duration::from_millis(*v)).collect()
}

#[test]
fn retryable_statuses_exhaust_five_attempts_keep_the_slot_failed_and_retain_the_span() {
    for status in [408_u16, 425, 429, 500, 502, 503, 504] {
        let script = Script::new(vec![Reply1::Status(status)]);
        let rig = rig(script.clone(), options());
        rig.emit("a");
        assert!(rig.exporter.flush(FLUSH));
        assert_eq!(script.calls(), 5, "status {status}");
        assert_eq!(
            *rig.sleeps.lock().unwrap(),
            ms(&[100, 200, 400, 800]),
            "status {status}"
        );
        // Never advance complete_through past a failed export.
        assert_eq!(
            rig.sequence.declaration().current.complete_through,
            0,
            "status {status}"
        );
        let stats = rig.exporter.stats();
        assert_eq!((stats.exported, stats.retained), (0, 1), "status {status}");
        let kinds: Vec<_> = rig.errors.lock().unwrap().iter().map(|e| e.kind).collect();
        assert_eq!(kinds, [ExportErrorKind::Failed], "status {status}");
    }
}

#[test]
fn retained_failures_are_re_sent_and_complete_through_catches_up() {
    let script = Script::new(
        vec![Reply1::Status(503); 5]
            .into_iter()
            .chain([Reply1::Status(200)])
            .collect(),
    );
    let rig = rig(script.clone(), options());
    rig.emit("a");
    assert!(rig.exporter.flush(FLUSH));
    assert_eq!(rig.sequence.declaration().current.complete_through, 0);
    rig.exporter.retry_retained(FLUSH);
    for _ in 0..500 {
        if rig.sequence.declaration().current.complete_through == 1 {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(rig.sequence.declaration().current.complete_through, 1);
    assert_eq!(rig.exporter.stats().retained, 0);
}

#[test]
fn other_statuses_are_final_and_never_retried() {
    for status in [400_u16, 401, 403, 404, 409, 410, 413, 422, 501, 505] {
        let script = Script::new(vec![Reply1::Status(status)]);
        let rig = rig(script.clone(), options());
        rig.emit("a");
        assert!(rig.exporter.flush(FLUSH));
        assert_eq!(script.calls(), 1, "status {status}");
        assert!(rig.sleeps.lock().unwrap().is_empty(), "status {status}");
        assert_eq!(rig.exporter.stats().retained, 0, "status {status}");
        assert_eq!(
            rig.sequence.declaration().current.complete_through,
            0,
            "status {status}"
        );
    }
}

#[test]
fn transport_errors_are_retried_until_an_answer_arrives() {
    let script = Script::new(vec![
        Reply1::TransportError,
        Reply1::TransportError,
        Reply1::Status(200),
    ]);
    let rig = rig(script.clone(), options());
    rig.emit("a");
    assert!(rig.exporter.flush(FLUSH));
    assert_eq!(script.calls(), 3);
    assert_eq!(*rig.sleeps.lock().unwrap(), ms(&[100, 200]));
    assert_eq!(rig.sequence.declaration().current.complete_through, 1);
    assert!(rig.errors.lock().unwrap().is_empty());
}

#[test]
fn retry_after_is_honored_on_429_and_503_within_the_cap_and_ignored_elsewhere() {
    let cases = [
        (429_u16, Duration::from_secs(2), Duration::from_secs(2)),
        (503, Duration::from_hours(1), Duration::from_secs(5)),
        (503, Duration::ZERO, Duration::from_millis(100)),
        (500, Duration::from_secs(4), Duration::from_millis(100)),
        (408, Duration::from_secs(4), Duration::from_millis(100)),
    ];
    for (status, after, expected) in cases {
        let script = Script::new(vec![
            Reply1::StatusRetryAfter(status, after),
            Reply1::Status(200),
        ]);
        let rig = rig(script, options());
        rig.emit("a");
        assert!(rig.exporter.flush(FLUSH));
        assert_eq!(
            *rig.sleeps.lock().unwrap(),
            [expected],
            "status {status} after {after:?}"
        );
    }
}

#[test]
fn a_custom_policy_changes_attempts_and_the_cap() {
    let script = Script::new(vec![Reply1::Status(502)]);
    let rig = rig(
        script.clone(),
        ExporterOptions {
            retry: RetryPolicy {
                max_attempts: 3,
                base: Duration::from_millis(10),
                cap: Duration::from_millis(15),
            },
            ..options()
        },
    );
    rig.emit("a");
    assert!(rig.exporter.flush(FLUSH));
    assert_eq!(script.calls(), 3);
    assert_eq!(*rig.sleeps.lock().unwrap(), ms(&[10, 15]));
}

#[test]
fn a_2xx_with_rejected_spans_is_final_and_leaves_the_slot_failed() {
    let script = Script::new(vec![Reply1::Body(
        200,
        partial_success_body(1, "admission refused"),
    )]);
    let rig = rig(script.clone(), options());
    rig.emit("a");
    assert!(rig.exporter.flush(FLUSH));
    assert_eq!(script.calls(), 1);
    assert_eq!(rig.sequence.declaration().current.complete_through, 0);
    assert_eq!(rig.exporter.stats().retained, 0);
    assert_eq!(
        rig.errors.lock().unwrap()[0].kind,
        ExportErrorKind::Rejected
    );
}

#[test]
fn a_2xx_with_an_undecodable_body_is_a_failure_not_a_pass() {
    let script = Script::new(vec![Reply1::Body(200, vec![0x0a, 0x7f])]);
    let rig = rig(script, options());
    rig.emit("a");
    assert!(rig.exporter.flush(FLUSH));
    assert_eq!(rig.sequence.declaration().current.complete_through, 0);
    assert_eq!(rig.errors.lock().unwrap()[0].kind, ExportErrorKind::Failed);
}

#[test]
fn a_duplicate_event_id_is_reported_never_retried_and_its_slot_stays_failed() {
    for marker in [
        "evidence_conflict: id held with other content",
        "identity_conflict: id held under another slot",
    ] {
        let script = Script::new(vec![
            Reply1::Body(200, partial_success_body(0, marker)),
            Reply1::Status(200),
        ]);
        let rig = rig(script.clone(), options());
        rig.emit("first");
        assert!(rig.exporter.flush(FLUSH));
        rig.emit("second");
        assert!(rig.exporter.flush(FLUSH));
        // One POST for the refused Event, none re-sent; the second Event exported.
        assert_eq!(script.calls(), 2, "{marker}");
        let errors = rig.errors.lock().unwrap().clone();
        assert_eq!(errors.len(), 1, "{marker}");
        assert_eq!(errors[0].kind, ExportErrorKind::DuplicateEventId);
        assert_eq!(rig.exporter.stats().duplicates, 1);
        assert_eq!(rig.exporter.stats().retained, 0);
        // Slot 2 is exported but slot 1 never reached Sentinel: complete_through must not pass it.
        let declared = rig.sequence.declaration().current;
        assert_eq!(
            (declared.last_emitted, declared.complete_through),
            (2, 0),
            "{marker}"
        );
        rig.exporter.retry_retained(Duration::from_millis(50));
        assert_eq!(
            rig.sequence.declaration().current.complete_through,
            0,
            "{marker}"
        );
    }
}

/// Blocks its first POST until released, then answers from `after`.
struct Gated {
    state: Mutex<(usize, bool)>,
    signal: Condvar,
    after: Mutex<Vec<Vec<u8>>>,
}

impl Gated {
    fn new(after: Vec<Vec<u8>>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new((0, false)),
            signal: Condvar::new(),
            after: Mutex::new(after),
        })
    }
    fn wait_entered(&self) {
        let mut state = self.state.lock().unwrap();
        while state.0 == 0 {
            state = self.signal.wait(state).unwrap();
        }
    }
    fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.signal.notify_all();
    }
}

impl Transport for Gated {
    fn post(&self, _p: &str, _h: &str, _b: &[u8]) -> Result<TransportResponse, String> {
        let first = {
            let mut state = self.state.lock().unwrap();
            state.0 += 1;
            let first = state.0 == 1;
            self.signal.notify_all();
            if first {
                while !state.1 {
                    state = self.signal.wait(state).unwrap();
                }
            }
            first
        };
        let body = if first {
            Vec::new()
        } else {
            self.after.lock().unwrap().remove(0)
        };
        Ok(TransportResponse {
            status: 200,
            retry_after: None,
            body,
        })
    }
}

#[test]
fn a_rejection_in_a_batch_is_isolated_to_the_refused_span() {
    // Span 1 goes alone (the worker is parked on it); spans 2 and 3 queue and share a batch.
    // Sentinel refuses that batch as a duplicate without naming the span, so the exporter
    // re-sends them one by one: span 2 is refused again, span 3 lands.
    let dup = || partial_success_body(0, "evidence_conflict");
    let gate = Gated::new(vec![dup(), dup(), Vec::new()]);
    let rig = rig(
        gate.clone(),
        ExporterOptions {
            batch_size: 2,
            ..options()
        },
    );
    rig.emit("one");
    gate.wait_entered();
    rig.emit("two");
    rig.emit("three");
    gate.release();
    assert!(rig.exporter.flush(FLUSH));
    let declared = rig.sequence.declaration().current;
    assert_eq!(
        (declared.last_emitted, declared.complete_through),
        (3, 1),
        "the refused slot 2 blocks slot 3"
    );
    let stats = rig.exporter.stats();
    assert_eq!(
        (stats.exported, stats.duplicates, stats.retained),
        (2, 1, 0)
    );
}

#[test]
fn a_full_queue_drops_the_new_event_and_fails_its_slot_without_blocking_span_end() {
    let gate = Gated::new(vec![]);
    let rig = rig(
        gate.clone(),
        ExporterOptions {
            queue_size: 1,
            batch_size: 1,
            ..options()
        },
    );
    rig.emit("in-flight");
    gate.wait_entered();
    rig.emit("queued");
    rig.emit("dropped");
    let kinds: Vec<_> = rig.errors.lock().unwrap().iter().map(|e| e.kind).collect();
    assert_eq!(kinds, [ExportErrorKind::QueueFull]);
    assert_eq!(rig.exporter.stats().dropped, 1);
    gate.after.lock().unwrap().extend([Vec::new(), Vec::new()]);
    gate.release();
    assert!(rig.exporter.flush(FLUSH));
    // Slots 1 and 2 exported; slot 3 was dropped, so complete_through stops at 2.
    let declared = rig.sequence.declaration().current;
    assert_eq!((declared.last_emitted, declared.complete_through), (3, 2));
}

#[test]
fn a_panicking_transport_never_reaches_the_span_path() {
    struct Boom;
    impl Transport for Boom {
        fn post(&self, _p: &str, _h: &str, _b: &[u8]) -> Result<TransportResponse, String> {
            panic!("transport exploded");
        }
    }
    let rig = rig(Arc::new(Boom), options());
    rig.emit("a");
    rig.emit("b");
    assert!(rig.exporter.flush(FLUSH));
    assert_eq!(rig.sequence.declaration().current.complete_through, 0);
    assert!(rig
        .errors
        .lock()
        .unwrap()
        .iter()
        .any(|e| e.kind == ExportErrorKind::Panicked));
}

#[test]
fn a_panicking_error_callback_is_absorbed() {
    let processor =
        sentinel_probe_sdk::ProbeSpanProcessor::builder("http://127.0.0.1:1", "probe-test")
            .transport(Script::new(vec![Reply1::Status(400)]))
            .options(ExporterOptions {
                synchronous: true,
                on_error: Some(Arc::new(|_| panic!("callback exploded"))),
                ..options()
            })
            .build()
            .unwrap();
    let exporter = Arc::clone(processor.exporter());
    let provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_span_processor(processor)
        .build();
    let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, "t");
    // The span has no Event id, so it is refused, the callback panics, and span end is unharmed.
    opentelemetry::trace::Span::end(&mut opentelemetry::trace::Tracer::start(&tracer, "x"));
    assert_eq!(exporter.stats().failed, 1);
}
