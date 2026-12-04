# Sentinel Rust Probe SDK

A Cargo crate (`sentinel-probe-sdk`) implementing the Rust Probe SDK for
[Sentinel](https://github.com/emet-labs/sentinel). It is the seventh SDK
([ADR-0032 addendum](../../docs/adr/0032-probe-sdks-publish-as-one-way-public-mirrors.md)) and
gives a Rust service everything the other six give theirs, in Rust's idiom. The retry policy,
the duplicate-Event-id rule and the completeness rules are the ones in [`../README.md`](../README.md).

## What it does

| Module | Duty | Go counterpart |
|---|---|---|
| `sequence` | `SequenceAllocator`: slots, epoch roll after a declared close, strictly greater epoch on restart | `emission/sequence.go` |
| `heartbeat` | `CompletenessHeartbeat`: `last_emitted`, `complete_through`, acknowledged Filter epoch, interval and on shutdown | `otlp/heartbeat.go` |
| `receiver` | `LogReceiver`: `POST /v1/logs` on a bindable address, decodes Verdicts, Event Filters and DecideResponses | `otlp/receiver.go` |
| `filter_store` | `FilterStore`: epoch-ordered held Filter, optionally persisted across restarts | `client/filterstore.go` |
| `filter` | Relevance projection (`apply_filter`, `selects`) | `filter/apply.go` |
| `exporter` | `AsyncExporter`: bounded queue, batches, retry policy, retained FAILED spans, duplicate-Event-id policy | `emission/async.go` |
| `processor` | `ProbeSpanProcessor`, an `opentelemetry_sdk` `SpanProcessor` (slot allocation, host stamping, Filter application) | `emission/tracer.go`, `hoststamp.go` |
| `wire` | Span, completeness and response encoding for the #398 trace contract | `otlp/span.go`, `logs.go` |
| `propagation` | `inject_parent_event_id` / `extract_parent_event_id` | `propagate/` |

## Design notes

- **Integration point.** Rust services trace with `opentelemetry` (directly or through
  `tracing-opentelemetry`). A `SpanProcessor` is the extension point both share, so the Probe is one
  processor on the provider, not a second tracing API. `on_start` allocates the Sequence slot and
  stamps the host-owned reserved keys; `on_end` queues the span. Neither can panic into the span
  path (`catch_unwind`), and neither blocks.
- **Epoch chain.** Heartbeat rows carry wire fields 8-11 (ADR-0024 amendment,
  `formal/wire-spec.md`): `attempted` (hook entries counted by `note_attempt()`, the first call
  in `on_start`, before the recording check; it also performs the roll `allocate()` would),
  `sealed_at`, `predecessor_epoch` and `superseded` (the previous epoch's re-send, with its
  original values). `attempted` is not persisted across a crash, one allocator per source
  identity, and `previous_epoch` sets `predecessor_epoch`. Like the Go SDK, `declare` takes the
  heartbeat's `producer_reported_at` so `sealed_at` shares its clock.
- **Blocking, threaded transport.** The exporter, the heartbeat and the receiver each own one
  `std::thread`; the HTTP client is `ureq` and the receiver is `tiny_http`. The SDK therefore
  needs no async runtime and works under any host runtime. The `http` feature adds a `Carrier` for
  `http::HeaderMap`; `tls` enables HTTPS endpoints.
- **Generated types.** `src/proto/` is a copy of the committed `gen/rust` tree, staged by
  `tools/stage-rust-sdk.sh` (digest-guarded, no network) and gitignored here. The crate is
  deliberately its own workspace root: the closed core's workspace does not adopt it, and a
  bare mirror clone builds without generation. The prost version is pinned to the one that wrote
  `gen/rust` (0.12.6).
- **Attribute keys.** The processor allows the `sentinel.*` span keys of the Go reference
  (event id, parent event id, sequence epoch and number, schema version, acknowledged Filter epoch,
  claimed sensitivity, claimed capabilities). Any other `sentinel.*` key is refused; span events
  may carry none.
- **Batches.** A refused or duplicate answer for a multi-span batch cannot say which span it
  concerns, so the exporter re-sends the spans one by one; only the refused slot stays FAILED.

## Non-goals

No blocking enforcement: the Decide gate (ADR-0023 gate 2) and the `decision_wait` and
`enforcement_gate` conformance suites are not implemented. Pushed `DecideResponse` logs are decoded
and handed to an optional callback; one with an unspecified or unknown action is refused with
400 and never reaches it, as in every other Probe SDK. No OTLP/gRPC, JSON or gzip.

## Development

```sh
just --justfile ../../justfile harness-probe-sdk-rust   # builds sentinel-periphery, runs everything
tools/stage-rust-sdk.sh   # stage src/proto from gen/rust (every just recipe does it)
cargo test --locked
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo fmt --check
```
