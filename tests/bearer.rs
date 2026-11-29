//! The client credential a Probe presents as `Authorization: Bearer` (#705): absent by
//! default, sent on `/v1/traces` and `/v1/logs` when configured, refused when blank, not a
//! `b64token`, or set where it would be silently dropped.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Script, Stub};
use opentelemetry::trace::{Span as _, Tracer as _};
use opentelemetry_sdk::trace::SdkTracerProvider;
use sentinel_probe_sdk::{
    CompletenessHeartbeat, DeclarationSource, HeartbeatConfig, HostStamp, HttpTransport,
    ProbeSpanProcessor, SequenceAllocator, SequenceOptions, Transport,
};

const FLUSH: Duration = Duration::from_secs(10);

/// Exports one span through the builder (with `builder_token`) and one completeness signal
/// through a heartbeat over an `HttpTransport` (with `transport_token`).
fn export_both(stub: &Stub, builder_token: Option<&str>, transport_token: Option<&str>) {
    let sequence = Arc::new(
        SequenceAllocator::new(SequenceOptions {
            now: Some(Arc::new(|| 1_794_000_000_000 * 1_000_000)),
            ..SequenceOptions::default()
        })
        .unwrap(),
    );
    let mut builder = ProbeSpanProcessor::builder(stub.base.clone(), "shop-inventory")
        .sequence(Arc::clone(&sequence))
        .host_stamp(HostStamp {
            source_handle: "shop-inventory".to_owned(),
            schema_version: "1".to_owned(),
            claimed_sensitivity: String::new(),
        });
    if let Some(token) = builder_token {
        builder = builder.bearer_token(token);
    }
    let processor = builder.build().unwrap();
    let exporter = Arc::clone(processor.exporter());
    let provider = SdkTracerProvider::builder()
        .with_span_processor(processor)
        .build();
    let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, "inventory");
    tracer.start("inventory.reserve").end();
    assert!(exporter.flush(FLUSH));

    let mut http = HttpTransport::new(&stub.base, Duration::from_secs(5)).unwrap();
    if let Some(token) = transport_token {
        http = http.with_bearer_token(token).unwrap();
    }
    let transport: Arc<dyn Transport> = Arc::new(http);
    let source: Arc<dyn DeclarationSource> = Arc::clone(&sequence) as Arc<dyn DeclarationSource>;
    let heartbeat = CompletenessHeartbeat::start(HeartbeatConfig {
        source: Some(source),
        transport: Some(transport),
        source_handle: "shop-inventory".to_owned(),
        manual: true,
        ..HeartbeatConfig::default()
    })
    .unwrap();
    assert!(heartbeat.shutdown().iter().all(|r| r.accepted));
    drop(provider);
}

#[test]
fn no_bearer_token_sends_no_authorization() {
    let stub = Stub::accepting();
    export_both(&stub, None, None);
    let (traces, logs) = (stub.captured("/v1/traces"), stub.captured("/v1/logs"));
    assert!(!traces.is_empty() && logs.len() == 1);
    assert!(traces
        .iter()
        .chain(&logs)
        .all(|r| r.authorization.is_none()));
}

#[test]
fn bearer_token_reaches_traces_and_logs() {
    let stub = Stub::accepting();
    export_both(&stub, Some(" probe-token "), Some("a-b.c_d~e+f/g=="));
    let traces = stub.captured("/v1/traces");
    assert!(!traces.is_empty());
    for request in &traces {
        assert_eq!(request.authorization.as_deref(), Some("Bearer probe-token"));
        assert_eq!(request.source_handle.as_deref(), Some("shop-inventory"));
    }
    let logs = stub.captured("/v1/logs");
    assert_eq!(logs.len(), 1);
    assert_eq!(
        logs[0].authorization.as_deref(),
        Some("Bearer a-b.c_d~e+f/g==")
    );
    assert_eq!(logs[0].source_handle.as_deref(), Some("shop-inventory"));
}

#[test]
fn invalid_bearer_tokens_are_refused_without_echoing_them() {
    for token in ["", "  ", "two words", "a=b", "===", "tok\r\nx-evil: 1"] {
        let Err(refusal) = ProbeSpanProcessor::builder("http://127.0.0.1:1", "probe-test")
            .bearer_token(token)
            .build()
        else {
            panic!("{token:?} accepted by the builder");
        };
        assert_eq!(refusal.code, "invalid-bearer-token", "{token:?}");
        let transport = HttpTransport::new("http://127.0.0.1:1", Duration::from_secs(1))
            .unwrap()
            .with_bearer_token(token)
            .unwrap_err();
        assert_eq!(transport.code, "invalid-bearer-token", "{token:?}");
        for shown in [refusal.to_string(), transport.to_string()] {
            assert!(
                token.trim().is_empty() || !shown.contains(token.trim()),
                "{shown}"
            );
        }
    }
}

#[test]
fn bearer_token_beside_a_custom_transport_is_refused() {
    let Err(refusal) = ProbeSpanProcessor::builder("http://127.0.0.1:1", "probe-test")
        .bearer_token("probe-token")
        .transport(Script::new(Vec::new()))
        .build()
    else {
        panic!("a token beside a custom transport was accepted");
    };
    assert_eq!(refusal.code, "bearer-token-unused");
    assert!(!refusal.to_string().contains("probe-token"));
}
