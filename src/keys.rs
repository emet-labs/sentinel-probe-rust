//! Attribute keys, payload types and the source-handle header of the Probe wire (#398).

/// Span attribute: the Event id. A span id is never written here.
pub const ATTRIBUTE_EVENT_ID: &str = "sentinel.event.id";
/// Span attribute: the parent Event id (the causal predecessor).
pub const ATTRIBUTE_PARENT_EVENT_ID: &str = "sentinel.parent.event.id";
/// Span attribute: the Sequence Epoch of the Event's slot.
pub const ATTRIBUTE_SEQUENCE_EPOCH: &str = "sentinel.sequence.epoch";
/// Span attribute: the sequence number of the Event's slot.
pub const ATTRIBUTE_SEQUENCE_NUMBER: &str = "sentinel.sequence.number";
/// Span attribute: the contract version the Event conforms to.
pub const ATTRIBUTE_SCHEMA_VERSION: &str = "sentinel.schema.version";
/// Span attribute: the Filter epoch the Probe had acknowledged when it emitted.
pub const ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH: &str = "sentinel.acknowledged_filter_epoch";
/// Span attribute: the claimed sensitivity, a proto enum name such as `SENSITIVITY_INTERNAL`.
pub const ATTRIBUTE_CLAIMED_SENSITIVITY: &str = "sentinel.claimed_sensitivity";
/// Span attribute: claimed capabilities, proto enum names.
pub const ATTRIBUTE_CLAIMED_CAPABILITIES: &str = "sentinel.claimed_capabilities";

/// Log attribute: the payload type of the protobuf body.
pub const ATTRIBUTE_PAYLOAD_TYPE: &str = "sentinel.payload.type";
/// Log attribute: present only on a `DecideResponse`.
pub const ATTRIBUTE_REQUEST_ID: &str = "sentinel.request_id";
/// Log attribute: present only on completeness.
pub const ATTRIBUTE_SOURCE_HANDLE: &str = "sentinel.source_handle";

/// Payload type of a producer completeness signal.
pub const PAYLOAD_COMPLETENESS: &str = "sentinel.model.v1.ProducerCompletenessSignal";
/// Payload type of an Event Filter.
pub const PAYLOAD_EVENT_FILTER: &str = "sentinel.model.v1.EventFilter";
/// Payload type of a Verdict.
pub const PAYLOAD_VERDICT: &str = "sentinel.model.v1.Verdict";
/// Payload type of a decision answer.
pub const PAYLOAD_DECIDE_RESPONSE: &str = "sentinel.probe.v1.DecideResponse";

/// The deployment handle header on every OTLP/HTTP request.
pub const SOURCE_HANDLE_HEADER: &str = "x-sentinel-source-handle";

pub(crate) const PROTOBUF_MEDIA_TYPE: &str = "application/x-protobuf";

pub(crate) fn is_sentinel(key: &str) -> bool {
    key.starts_with("sentinel.")
}
