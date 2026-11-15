//! A Probe in one file: the sequence allocator, the Event Filter receiver, the span
//! processor and the completeness heartbeat, wired the way a service wires them.
//!
//! `cargo run --example quickstart` needs a Sentinel on `SENTINEL_URL` (default
//! `http://127.0.0.1:8080`) that admits the `SENTINEL_SOURCE_HANDLE` handle.

use std::sync::Arc;
use std::time::Duration;

use opentelemetry::trace::{Span as _, Tracer as _, TracerProvider as _};
use opentelemetry_sdk::trace::SdkTracerProvider;
use sentinel_probe_sdk::{
    CompletenessHeartbeat, DeclarationSource, ExporterOptions, FilterStore, HeartbeatConfig,
    HostStamp, HttpTransport, LogReceiver, ProbeSpanProcessor, ReceiverOptions, SequenceAllocator,
    SequenceOptions,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sentinel =
        std::env::var("SENTINEL_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".to_owned());
    let handle =
        std::env::var("SENTINEL_SOURCE_HANDLE").unwrap_or_else(|_| "checkout-service".to_owned());

    // The held Event Filter survives a restart: a restarted Probe acknowledges its last
    // Filter epoch before Sentinel pushes again.
    let filters = Arc::new(FilterStore::persisted(
        std::env::temp_dir().join("probe-filter.pb"),
    ));

    // Sentinel pushes Verdicts and Event Filters here. Point SENTINEL_PROBE_LOG_URL at
    // `receiver.url()`; bind 0.0.0.0:4319 in a container.
    let mut receiver_options = ReceiverOptions::new(Arc::clone(&filters));
    receiver_options.on_verdict = Some(Arc::new(|verdict| println!("verdict {}", verdict.id)));
    let receiver = LogReceiver::start(receiver_options)?;
    println!("log receiver at {}", receiver.url());

    // One allocator per source. Persist the last epoch and pass it as `previous_epoch` if
    // your clock can step backwards across a restart.
    let sequence = Arc::new(SequenceAllocator::new(SequenceOptions::default())?);

    let processor = ProbeSpanProcessor::builder(&sentinel, &handle)
        .sequence(Arc::clone(&sequence))
        .filter_store(Arc::clone(&filters))
        .host_stamp(HostStamp {
            source_handle: handle.clone(),
            schema_version: "1.0.0".to_owned(),
            claimed_sensitivity: "SENSITIVITY_INTERNAL".to_owned(),
        })
        .options(ExporterOptions {
            on_error: Some(Arc::new(|error| eprintln!("probe export: {error}"))),
            ..ExporterOptions::default()
        })
        .build()?;
    let exporter = Arc::clone(processor.exporter());
    let provider = SdkTracerProvider::builder()
        .with_span_processor(processor)
        .build();
    let tracer = provider.tracer("checkout");

    let heartbeat_filters = Arc::clone(&filters);
    let source: Arc<dyn DeclarationSource> = Arc::clone(&sequence) as Arc<dyn DeclarationSource>;
    let heartbeat = CompletenessHeartbeat::start(HeartbeatConfig {
        source: Some(source),
        transport: Some(Arc::new(HttpTransport::new(
            &sentinel,
            Duration::from_secs(5),
        )?)),
        source_handle: handle,
        filter_epoch: Some(Arc::new(move || heartbeat_filters.epoch())),
        ..HeartbeatConfig::default()
    })?;

    // The span name is the Event kind.
    let mut span = tracer.start("checkout.charge.completed");
    // ... the work the Specification watches ...
    span.end();

    // On a clean exit: let exports settle, then send the final completeness report.
    let _ = exporter.flush(Duration::from_secs(5));
    let _ = heartbeat.shutdown();
    let _ = provider.shutdown();
    receiver.shutdown();
    Ok(())
}
