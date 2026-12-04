//! Sentinel Probe SDK for Rust.
//!
//! A Probe is the in-process half of Sentinel's evidence path. This crate gives a Rust
//! service, instrumented with the `OpenTelemetry` SDK, everything the other Probe SDKs give
//! theirs:
//!
//! - a [`SequenceAllocator`] that stamps every Event with a (Sequence Epoch, sequence number)
//!   slot and tracks what became of each slot;
//! - a [`CompletenessHeartbeat`] that declares `last_emitted`, `complete_through` and the
//!   acknowledged Filter epoch as a `ProducerCompletenessSignal`;
//! - a [`LogReceiver`] that accepts the Event Filter (and Verdicts) Sentinel pushes back over
//!   OTLP logs into a [`FilterStore`], optionally persisted across restarts;
//! - [`ProbeSpanProcessor`], an `opentelemetry_sdk` `SpanProcessor` that exports ended spans
//!   as OTLP/HTTP protobuf to `/v1/traces` through a bounded background exporter with the
//!   shared retry policy ([`RetryPolicy`]);
//! - [`inject_parent_event_id`] / [`extract_parent_event_id`] for the cross-service causal edge.
//!
//! # Integration shape
//!
//! Rust services trace with `opentelemetry` (directly, or through `tracing-opentelemetry`,
//! which feeds the same SDK). A `SpanProcessor` is the extension point both share, so the
//! Probe is one processor registered on the provider rather than a second tracing API. The
//! processor never panics from the span path: every hook is wrapped and reports through
//! [`ExportError`] callbacks instead.
//!
//! Missing evidence is never a pass: a slot becomes exported only after an HTTP 2xx with zero
//! rejected spans, and `complete_through` never passes a failed or in-flight slot.
#![cfg_attr(docsrs, feature(doc_cfg))]

mod bearer;
mod epoch_state;
mod error;
mod exporter;
mod filter;
mod filter_store;
#[rustfmt::skip]
mod proto;
mod heartbeat;
mod int128;
mod keys;
mod policy;
mod processor;
mod propagation;
mod receiver;
mod sequence;
mod transport;
mod wire;

pub use epoch_state::{save_sealed_epoch, take_sealed_epoch};
pub use error::Refusal;
pub use exporter::{AsyncExporter, ExportError, ExportErrorKind, ExporterOptions, ExporterStats};
pub use filter::{apply_filter, selects};
pub use filter_store::FilterStore;
pub use heartbeat::{
    CompletenessHeartbeat, CompletenessReport, HeartbeatConfig, HeartbeatError, HeartbeatErrorCode,
    DEFAULT_HEARTBEAT_INTERVAL,
};
pub use int128::{from_i128, from_i64, to_i128};
pub use keys::{
    ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH, ATTRIBUTE_CLAIMED_CAPABILITIES,
    ATTRIBUTE_CLAIMED_SENSITIVITY, ATTRIBUTE_EVENT_ID, ATTRIBUTE_PARENT_EVENT_ID,
    ATTRIBUTE_PAYLOAD_TYPE, ATTRIBUTE_REQUEST_ID, ATTRIBUTE_SCHEMA_VERSION,
    ATTRIBUTE_SEQUENCE_EPOCH, ATTRIBUTE_SEQUENCE_NUMBER, ATTRIBUTE_SOURCE_HANDLE,
    PAYLOAD_COMPLETENESS, PAYLOAD_DECIDE_RESPONSE, PAYLOAD_EVENT_FILTER, PAYLOAD_VERDICT,
    SOURCE_HANDLE_HEADER,
};
pub use policy::{is_retryable_status, RetryPolicy};
pub use processor::{EventIds, HostStamp, ProbeSpanProcessor, ProbeSpanProcessorBuilder};
pub use propagation::{
    extract_parent_event_id, inject_parent_event_id, Carrier, ParentEventId, PARENT_EVENT_ID_HEADER,
};
pub use proto::model::v1 as model;
pub use proto::probe::v1 as probe;
pub use receiver::{
    decode_inbound_logs, Inbound, LogReceiver, ReceiverOptions, DEFAULT_RECEIVER_ADDR,
};
pub use sequence::{
    Clock, DeclarationSource, EpochDeclaration, FilteredRange, SequenceAllocator,
    SequenceDeclaration, SequenceError, SequenceErrorCode, SequenceOptions, Slot, SEQUENCE_MAX,
};
pub use transport::{HttpTransport, Transport, TransportResponse};
pub use wire::{
    build_trace_export, decode_completeness, decode_trace_export, encode_completeness,
    partial_success, ExportOptions, ExportedEvent, PartialSuccess,
};
