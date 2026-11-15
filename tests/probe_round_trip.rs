//! The Probe end to end against a loopback OTLP receiver: span export, completeness
//! heartbeat, Event Filter receiver, persistence across a restart, parent edges.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{rig, Reply1, Script, Stub};
use opentelemetry::trace::{
    Span as _, SpanContext, SpanId, TraceContextExt as _, TraceFlags, TraceId, TraceState,
    Tracer as _,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::trace::SdkTracerProvider;
use sentinel_probe_sdk::model::{EventFilter, SpecificationFilter};
use sentinel_probe_sdk::{
    decode_completeness, decode_trace_export, CompletenessHeartbeat, DeclarationSource,
    ExportErrorKind, ExportOptions, ExporterOptions, FilterStore, HeartbeatConfig, HostStamp,
    HttpTransport, LogReceiver, ParentEventId, ProbeSpanProcessor, ReceiverOptions,
    SequenceAllocator, SequenceOptions, Transport,
};

const FLUSH: Duration = Duration::from_secs(10);

fn fixed_sequence() -> Arc<SequenceAllocator> {
    Arc::new(
        SequenceAllocator::new(SequenceOptions {
            now: Some(Arc::new(|| 1_794_000_000_000 * 1_000_000)),
            ..SequenceOptions::default()
        })
        .unwrap(),
    )
}

#[test]
fn a_probe_exports_stamped_spans_over_http_and_declares_completeness() {
    let stub = Stub::accepting();
    let sequence = fixed_sequence();
    let filters = Arc::new(FilterStore::default());
    let processor = ProbeSpanProcessor::builder(stub.base.clone(), "shop-inventory")
        .sequence(Arc::clone(&sequence))
        .filter_store(Arc::clone(&filters))
        .host_stamp(HostStamp {
            source_handle: "shop-inventory".to_owned(),
            schema_version: "1".to_owned(),
            claimed_sensitivity: String::new(),
        })
        .build()
        .unwrap();
    let exporter = Arc::clone(processor.exporter());
    let event_ids = processor.event_ids();
    let provider = SdkTracerProvider::builder()
        .with_resource(
            opentelemetry_sdk::Resource::builder_empty()
                .with_service_name("shop-inventory")
                .build(),
        )
        .with_span_processor(processor)
        .build();
    let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, "inventory");

    let parent = tracer.start("inventory.reserve");
    let cx = Context::current_with_span(parent);
    let mut child = tracer.start_with_context("inventory.commit", &cx);
    child.set_attribute(KeyValue::new("sku", "abc"));
    // The Event id a service sends downstream as x-sentinel-parent-event-id.
    let child_cx = Context::new().with_remote_span_context(child.span_context().clone());
    let child_event_id = event_ids
        .of(&child_cx)
        .expect("the stamped Event id of the child span");
    child.end();
    cx.span().end();
    assert!(exporter.flush(FLUSH));

    let trace_posts = stub.captured("/v1/traces");
    assert!(!trace_posts.is_empty());
    assert!(trace_posts
        .iter()
        .all(|r| r.source_handle.as_deref() == Some("shop-inventory")));
    assert!(trace_posts
        .iter()
        .all(|r| r.content_type.as_deref() == Some("application/x-protobuf")));
    let mut events = Vec::new();
    for request in &trace_posts {
        events.extend(decode_trace_export(&request.body).unwrap());
    }
    events.sort_by_key(|e| e.sequence_number);
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|e| e.id.starts_with("shop-inventory:")));
    let by_kind = |kind: &str| events.iter().find(|e| e.kind == kind).unwrap();
    assert!(by_kind("inventory.reserve").predecessors.is_empty());
    assert_eq!(by_kind("inventory.commit").id, child_event_id);
    assert_eq!(
        by_kind("inventory.commit").predecessors,
        [by_kind("inventory.reserve").id.clone()]
    );
    assert_eq!(
        events.iter().map(|e| e.sequence_number).collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(events.iter().all(|e| e.sequence_epoch == sequence.epoch()));
    assert_eq!(sequence.declaration().current.complete_through, 2);

    // The heartbeat reports through the same transport to /v1/logs.
    let transport: Arc<dyn Transport> =
        Arc::new(HttpTransport::new(&stub.base, Duration::from_secs(5)).unwrap());
    let source: Arc<dyn DeclarationSource> = Arc::clone(&sequence) as Arc<dyn DeclarationSource>;
    let heartbeat_filters = Arc::clone(&filters);
    let heartbeat = CompletenessHeartbeat::start(HeartbeatConfig {
        source: Some(source),
        transport: Some(transport),
        source_handle: "shop-inventory".to_owned(),
        filter_epoch: Some(Arc::new(move || heartbeat_filters.epoch())),
        manual: true,
        ..HeartbeatConfig::default()
    })
    .unwrap();
    let reports = heartbeat.shutdown();
    assert!(reports.iter().all(|r| r.accepted));
    let logs = stub.captured("/v1/logs");
    assert_eq!(logs.len(), 1);
    assert_eq!(logs[0].source_handle.as_deref(), Some("shop-inventory"));
    let (handle, signal) = decode_completeness(&logs[0].body).unwrap();
    assert_eq!(handle, "shop-inventory");
    assert_eq!(
        (
            signal.last_emitted,
            signal.complete_through,
            signal.acknowledged_filter_epoch
        ),
        (Some(2), Some(2), Some(0))
    );
    drop(provider);
}

fn remote_context(parent_event_id: Option<&str>) -> Context {
    let remote = SpanContext::new(
        TraceId::from_bytes([7; 16]),
        SpanId::from_bytes([9; 8]),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    );
    let cx = Context::new().with_remote_span_context(remote);
    parent_event_id.map_or(cx.clone(), |id| ParentEventId::attach(&cx, id))
}

#[test]
fn a_remote_parent_event_id_becomes_the_causal_edge() {
    let stub = Stub::accepting();
    let transport = Arc::new(HttpTransport::new(&stub.base, Duration::from_secs(5)).unwrap());
    let rig = rig(transport, ExporterOptions::default());
    let mut span = rig.tracer.start_with_context(
        "inventory.reserve",
        &remote_context(Some("shop-order:evt-1")),
    );
    span.end();
    assert!(rig.exporter.flush(FLUSH));
    let events = decode_trace_export(&stub.captured("/v1/traces")[0].body).unwrap();
    assert_eq!(events[0].predecessors, ["shop-order:evt-1"]);
    assert_eq!(rig.sequence.declaration().current.complete_through, 1);
}

#[test]
fn an_unattributed_remote_parent_is_refused_unless_allowed_and_then_exports_as_a_root() {
    // Strict: a remote parent with no Event id is refused and the slot stays FAILED.
    let strict = Stub::accepting();
    let rig_strict = rig(
        Arc::new(HttpTransport::new(&strict.base, Duration::from_secs(5)).unwrap()),
        ExporterOptions::default(),
    );
    let mut span = rig_strict
        .tracer
        .start_with_context("inventory.reserve", &remote_context(None));
    span.end();
    assert!(rig_strict.exporter.flush(FLUSH));
    assert!(strict.captured("/v1/traces").is_empty());
    assert_eq!(
        rig_strict.errors.lock().unwrap()[0].kind,
        ExportErrorKind::Refused
    );
    assert_eq!(
        rig_strict.sequence.declaration().current.complete_through,
        0
    );

    // Allowed: trace_posts with no causal edge and no parent span id on the wire.
    let lenient = Stub::accepting();
    let options = ExporterOptions {
        export: ExportOptions {
            allow_unattributed_remote_parent: true,
        },
        ..ExporterOptions::default()
    };
    let rig_lenient = rig(
        Arc::new(HttpTransport::new(&lenient.base, Duration::from_secs(5)).unwrap()),
        options,
    );
    let mut span = rig_lenient
        .tracer
        .start_with_context("inventory.reserve", &remote_context(None));
    span.end();
    assert!(rig_lenient.exporter.flush(FLUSH));
    let events = decode_trace_export(&lenient.captured("/v1/traces")[0].body).unwrap();
    assert!(events[0].predecessors.is_empty());
    assert_eq!(
        rig_lenient.sequence.declaration().current.complete_through,
        1
    );
}

#[test]
fn a_span_the_filter_does_not_select_is_not_exported_and_does_not_advance_completeness() {
    let script = Script::new(vec![Reply1::Status(200)]);
    let rig = rig(script.clone(), ExporterOptions::default());
    let selecting = EventFilter {
        epoch: Some(4),
        specifications: vec![SpecificationFilter {
            specification_id: "spec".to_owned(),
            event_match: Some(sentinel_probe_sdk::model::EventMatch {
                event_kinds: vec!["wanted".to_owned()],
                ..sentinel_probe_sdk::model::EventMatch::default()
            }),
            ..SpecificationFilter::default()
        }],
        ..EventFilter::default()
    };
    assert!(rig.filters.set(selecting));
    rig.emit("wanted");
    rig.emit("irrelevant");
    assert!(rig.exporter.flush(FLUSH));
    assert_eq!(script.calls(), 1);
    let declared = rig.sequence.declaration();
    assert_eq!(
        (
            declared.current.last_emitted,
            declared.current.complete_through
        ),
        (2, 1)
    );
    assert_eq!(declared.filtered.len(), 1);
    assert_eq!(declared.filtered[0].filter_epoch, 4);
    // The wanted span carried the acknowledged epoch it saw at start (0: the Filter arrived first).
    let events = decode_trace_export(&script.bodies.lock().unwrap()[0]).unwrap();
    assert_eq!(events[0].kind, "wanted");
}

fn post_log(url: &str, body: &[u8], content_type: &str) -> u16 {
    let agent: ureq::Agent = ureq::Agent::config_builder()
        .http_status_as_error(false)
        .build()
        .into();
    agent
        .post(url)
        .header("content-type", content_type)
        .send(body)
        .unwrap()
        .status()
        .as_u16()
}

#[test]
fn the_receiver_applies_pushed_filters_under_the_epoch_order_and_persists_them() {
    let dir = std::env::temp_dir().join(format!("sentinel-probe-rx-{}", fastrand::u64(..)));
    let path = dir.join("filter.pb");
    let golden = std::fs::read(common::testdata().join("otlp").join("event-filter.bin")).unwrap();
    let verdict = std::fs::read(common::testdata().join("otlp").join("verdict.bin")).unwrap();

    let store = Arc::new(FilterStore::persisted(&path));
    let verdicts = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&verdicts);
    let mut options = ReceiverOptions::new(Arc::clone(&store));
    options.addr = "127.0.0.1:0".to_owned();
    options.on_verdict = Some(Arc::new(move |v| seen.lock().unwrap().push(v.id)));
    let receiver = LogReceiver::start(options).unwrap();
    assert!(receiver.local_addr().port() != 0);

    assert_eq!(
        post_log(&receiver.url(), &golden, "application/x-protobuf"),
        200
    );
    assert_eq!(store.epoch(), Some(9));
    // Re-delivery at the same epoch and a verdict are accepted without changing the Filter.
    assert_eq!(
        post_log(
            &receiver.url(),
            &golden,
            "application/x-protobuf; charset=binary"
        ),
        200
    );
    assert_eq!(
        post_log(&receiver.url(), &verdict, "application/x-protobuf"),
        200
    );
    assert_eq!(verdicts.lock().unwrap().len(), 1);
    // Wrong media type, malformed body and an unknown path are refused.
    assert_eq!(post_log(&receiver.url(), &golden, "application/json"), 415);
    assert_eq!(
        post_log(&receiver.url(), b"\xff\xff\xff", "application/x-protobuf"),
        400
    );
    assert_eq!(
        post_log(
            &receiver.url().replace("/v1/logs", "/v1/other"),
            &golden,
            "application/x-protobuf"
        ),
        404
    );
    receiver.shutdown();

    // A restarted Probe acknowledges the persisted epoch before Sentinel pushes again.
    let restarted = FilterStore::persisted(&path);
    assert_eq!(restarted.epoch(), Some(9));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn the_receiver_binds_a_container_address() {
    let mut options = ReceiverOptions::new(Arc::new(FilterStore::default()));
    options.addr = "0.0.0.0:0".to_owned();
    let receiver = LogReceiver::start(options).unwrap();
    assert!(receiver.local_addr().ip().is_unspecified());
    assert_eq!(
        post_log(
            &format!("http://127.0.0.1:{}/v1/logs", receiver.local_addr().port()),
            b"",
            "application/x-protobuf"
        ),
        200
    );
}

#[test]
fn a_probe_without_a_reachable_sentinel_never_blocks_or_panics_and_reports_the_gap() {
    // Port 1 refuses connections: every attempt is a transport error.
    let sequence = fixed_sequence();
    let errors = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&errors);
    let processor = ProbeSpanProcessor::builder("http://127.0.0.1:1", "probe-test")
        .sequence(Arc::clone(&sequence))
        .host_stamp(HostStamp {
            source_handle: "probe-test".to_owned(),
            schema_version: "1".to_owned(),
            claimed_sensitivity: String::new(),
        })
        .options(ExporterOptions {
            retry: sentinel_probe_sdk::RetryPolicy {
                max_attempts: 2,
                base: Duration::from_millis(1),
                cap: Duration::from_millis(2),
            },
            on_error: Some(Arc::new(move |e| sink.lock().unwrap().push(e.kind))),
            ..ExporterOptions::default()
        })
        .build()
        .unwrap();
    let exporter = Arc::clone(processor.exporter());
    let provider = SdkTracerProvider::builder()
        .with_span_processor(processor)
        .build();
    let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, "t");
    tracer.start("x").end();
    assert!(exporter.flush(FLUSH));
    assert_eq!(errors.lock().unwrap().as_slice(), [ExportErrorKind::Failed]);
    assert_eq!(sequence.declaration().current.complete_through, 0);
}

#[test]
fn acknowledging_a_filter_never_drops_a_span() {
    let stub = Stub::accepting();
    let filters = Arc::new(FilterStore::default());
    // A Filter that selects no kind this service emits.
    assert!(filters.set(EventFilter {
        epoch: Some(6),
        ..EventFilter::default()
    }));
    let sequence = fixed_sequence();
    let processor = ProbeSpanProcessor::builder(stub.base.clone(), "probe-test")
        .sequence(Arc::clone(&sequence))
        .acknowledge_filter(Arc::clone(&filters))
        .host_stamp(HostStamp {
            source_handle: "probe-test".to_owned(),
            schema_version: "1".to_owned(),
            claimed_sensitivity: String::new(),
        })
        .build()
        .unwrap();
    let exporter = Arc::clone(processor.exporter());
    let provider = SdkTracerProvider::builder()
        .with_span_processor(processor)
        .build();
    opentelemetry::trace::TracerProvider::tracer(&provider, "t")
        .start("POST /reserve")
        .end();
    assert!(exporter.flush(FLUSH));
    assert_eq!(stub.captured("/v1/traces").len(), 1);
    assert_eq!(sequence.declaration().current.complete_through, 1);
    assert!(sequence.declaration().filtered.is_empty());
}
