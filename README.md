# Rust Probe SDK for Sentinel

[![CI](https://github.com/emet-labs/sentinel-probe-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/emet-labs/sentinel-probe-rust/actions/workflows/ci.yml)
[![License: MPL-2.0](https://img.shields.io/badge/License-MPL--2.0-informational.svg)](LICENSE)

The Rust Probe SDK for [Sentinel](https://github.com/emet-labs) — instrument a Rust service as a
Sentinel **Probe**: the in-process component that reports what your application really did, as
Events, and receives Sentinel's Verdicts and Event Filters in return.

Sentinel verifies cross-system action sequences against Specifications you declare, using recorded
evidence rather than logs and dashboards. A Probe is how your code joins that contract. Missing
evidence is never a pass: until Sentinel can show it has seen everything a source emitted, a
Verdict that depends on that source stays Inconclusive.

## Requirements

- Rust 1.96 or newer (edition 2021).
- A [Sentinel](https://github.com/emet-labs) deployment reachable over HTTP, and a source handle
  that deployment admits.
- Your service traces with [`opentelemetry`](https://crates.io/crates/opentelemetry) 0.33
  (directly, or through `tracing-opentelemetry`, which feeds the same SDK). The Probe is one
  `SpanProcessor` on your tracer provider, not a second tracing API. The SDK needs no async
  runtime: its exporter, heartbeat and receiver each own one thread.

## Installation

The crate is not on crates.io. Until it is, use it as a Git dependency; the generated protobuf
types are committed, so a bare clone builds with no code generator:

```toml
[dependencies]
sentinel-probe-sdk = { git = "https://github.com/emet-labs/sentinel-probe-rust.git" }
```

Cargo features: `http` adds a header carrier for `http::HeaderMap`; `tls` enables HTTPS endpoints.

## Quickstart

The Probe wire is OTLP/HTTP protobuf, in both directions:

- each ended span is exported as one Event to Sentinel's `POST /v1/traces`, with the
  `x-sentinel-source-handle` header naming your source;
- completeness signals go to `POST /v1/logs` on the same base URL, with the same header;
- Sentinel posts Verdicts and published Event Filters as OTLP logs to the Probe's log receiver.

When your operator configures API authentication (`SENTINEL_API_TOKENS_FILE`), every route
also needs a client token: call `.bearer_token(token)` on `ProbeSpanProcessor::builder`, and
give the heartbeat `HttpTransport::new(url, timeout)?.with_bearer_token(token)?`; the SDK sends
it as `Authorization: Bearer`. A loopback Sentinel without a token file needs none. A blank or
non-`b64token` value is a `Refusal`, and so is a builder token beside a custom `.transport(..)`.

Start the receiver first, then start Sentinel with `SENTINEL_PROBE_LOG_URL` set to the
receiver's URL (`LogReceiver::url`), and publish the Specification only after the receiver is
listening. In a container, bind `0.0.0.0:4319` (`ReceiverOptions::addr`). Sentinel accepts
`Content-Type: application/x-protobuf`; the span name becomes the Event kind.
[`examples/quickstart.rs`](examples/quickstart.rs) is a complete program; its core is:

```rust
let filters = Arc::new(FilterStore::persisted("/var/lib/probe/filter.pb"));
let receiver = LogReceiver::start(ReceiverOptions::new(Arc::clone(&filters)))?;

let sequence = Arc::new(SequenceAllocator::new(SequenceOptions::default())?);
let processor = ProbeSpanProcessor::builder("http://sentinel:8080", "checkout-service")
    .sequence(Arc::clone(&sequence))
    .filter_store(Arc::clone(&filters))
    .host_stamp(HostStamp {
        source_handle: "checkout-service".into(),
        schema_version: "1.0.0".into(),
        claimed_sensitivity: "SENSITIVITY_INTERNAL".into(),
    })
    .build()?;
let exporter = Arc::clone(processor.exporter());
let provider = SdkTracerProvider::builder().with_span_processor(processor).build();

let heartbeat = CompletenessHeartbeat::start(HeartbeatConfig {
    source: Some(sequence as Arc<dyn DeclarationSource>),
    transport: Some(Arc::new(HttpTransport::new("http://sentinel:8080", Duration::from_secs(5))?)),
    source_handle: "checkout-service".into(),
    filter_epoch: Some(Arc::new(move || filters.epoch())),
    ..HeartbeatConfig::default()
})?;

// ... trace as usual: tracer.start("checkout.charge.completed") ...

// On a clean exit, once exports have settled, send the final completeness report.
exporter.flush(Duration::from_secs(5));
heartbeat.shutdown();
```

`HostStamp` makes the processor stamp the host-owned reserved keys when a span starts, without
overwriting any you set: `sentinel.event.id` (`<handle>:<uuid>`), `sentinel.parent.event.id`,
`sentinel.schema.version`, `sentinel.acknowledged_filter_epoch` and `sentinel.claimed_sensitivity`.
Any other `sentinel.*` span key is refused; span events may carry none.

### Across services

The caller's current Event id travels in the `x-sentinel-parent-event-id` header (with
`tracestate` `sentinel=<eventId>` as the fallback). On the calling side use
`inject_parent_event_id(&mut headers, &event_id)`. On the receiving side use
`extract_parent_event_id(&headers)` and start the span under
`ParentEventId::attach(&cx, id)`: the id becomes `sentinel.parent.event.id`. A caller that is not
a Probe sends neither; set `ExporterOptions { export: ExportOptions { allow_unattributed_remote_parent: true }, .. }`
and the Event is exported as a causal root, never with the caller's span id standing in for an
Event id. A *local* parent without an Event id is still refused.

## What the Probe does

| Type | Duty |
|---|---|
| `ProbeSpanProcessor` | The OpenTelemetry `SpanProcessor`: allocates the Sequence slot and stamps host keys at span start, queues the ended span, applies the held Event Filter. `Span::end` never blocks and never panics |
| `AsyncExporter` | Bounded queue, batching, the shared retry policy, retained FAILED spans, the duplicate-Event-id rule |
| `SequenceAllocator` | One per source. Slots, the epoch roll after a declared close, a strictly greater epoch on restart |
| `CompletenessHeartbeat` | `last_emitted`, `complete_through` and the acknowledged Filter epoch on `POST /v1/logs`, on an interval (15 s default) and at shutdown |
| `LogReceiver`, `FilterStore` | Receives Event Filters and Verdicts; the Filter is epoch-ordered and can persist across restarts |
| `apply_filter`, `selects` | Relevance projection: drops attributes no Specification needs. Never samples |

## Retry policy and completeness

An export is retried like every Probe SDK retries it: on a transport error and HTTP
408/425/429/500/502/503/504, with exponential backoff and jitter (5 attempts, 100 ms base, 5 s
cap by default; `RetryPolicy`), honoring `Retry-After` on 429 and 503 within the cap. Any other
status, or a 2xx with `rejected_spans > 0`, is final. A refused duplicate Event id
(`evidence_conflict` or `identity_conflict`) is reported as `ExportErrorKind::DuplicateEventId`,
is never retried, and leaves its slot FAILED.

**`complete_through` never runs ahead of the evidence.** A slot becomes exported only after an
HTTP 2xx with zero rejected spans. A failed, dropped or in-flight export holds it back, so the
Verdicts that depend on this source stay Inconclusive instead of passing. Failed spans are kept
and re-sent, so `complete_through` catches up once Sentinel answers again.

**A declared close seals the epoch.** A signal with `complete_through == last_emitted` closes the
Sequence Epoch, and the next allocation opens a greater one. A restarted process also needs a
strictly greater epoch: the default is the clock's Unix milliseconds; if your clock can step
backwards, persist the last epoch and pass it as `SequenceOptions::previous_epoch`.

## Status

- **Detect-only.** Sentinel ingests Events, evaluates Specifications and reports Verdicts. This
  SDK implements no blocking enforcement (the Decide gate); `DecideResponse` logs are decoded and
  handed to an optional callback. One with an unspecified or unknown action is refused with 400
  and never reaches the callback.
- **One wire.** OTLP/HTTP protobuf is the only Probe wire (no gRPC, JSON or gzip).
- **Candidate.** The first release is a candidate; the API and the wire may still change.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). This repository is a published mirror; pull requests are
reviewed and re-landed upstream.

## License

[MPL-2.0](LICENSE)

## Development environment (this mirror): Devbox + just

This repository pins its own toolchain — `devbox.json` + `devbox.lock` — and every task
runs inside it, the same convention as the Sentinel source repository:

    devbox install        # once; resolves devbox.lock
    devbox shell          # then `just --list` for the recipes

`build`, `test`, `lint` and `fmt-check` reuse the canonical gate names of the source
repository, scoped to this one language.

The toolchain is tested with Devbox 0.19.0. Devbox release installs are a launcher that
runs `DEVBOX_USE_VERSION` when it is set, so `export DEVBOX_USE_VERSION=0.19.0` keeps you
on the tested version.
