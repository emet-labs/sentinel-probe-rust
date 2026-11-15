//! The Probe wire (#398): span export encoding, completeness logs, and the response reader.

use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry::trace::{SpanId, SpanKind};
use opentelemetry::{Array, KeyValue, Value};
use opentelemetry_sdk::trace::SpanData;
use opentelemetry_sdk::Resource;
use prost::Message;

use crate::error::Refusal;
use crate::keys::{
    is_sentinel, ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH, ATTRIBUTE_CLAIMED_CAPABILITIES,
    ATTRIBUTE_CLAIMED_SENSITIVITY, ATTRIBUTE_EVENT_ID, ATTRIBUTE_PARENT_EVENT_ID,
    ATTRIBUTE_PAYLOAD_TYPE, ATTRIBUTE_SCHEMA_VERSION, ATTRIBUTE_SEQUENCE_EPOCH,
    ATTRIBUTE_SEQUENCE_NUMBER, ATTRIBUTE_SOURCE_HANDLE, PAYLOAD_COMPLETENESS,
};
use crate::model::ProducerCompletenessSignal;
use crate::proto::otlp_logs::opentelemetry::proto as lp;
use crate::proto::otlp_trace::opentelemetry::proto as tp;

use tp::common::v1 as common;
use tp::trace::v1 as trace;

/// Relaxations of the strict span contract where a refusal would make a mixed deployment
/// impossible.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExportOptions {
    /// Export a span whose parent is REMOTE and carries no `sentinel.parent.event.id` (its
    /// caller is not a Probe: a browser, a curl, an uninstrumented service). The Event is
    /// exported with no causal edge to that caller, never with the caller's span id standing
    /// in for an Event id, so a Binding that needs the edge stays Inconclusive. A LOCAL parent
    /// without `sentinel.parent.event.id` is still refused: the host owns that edge.
    pub allow_unattributed_remote_parent: bool,
}

fn finite(key: &str, number: f64) -> Result<(), Refusal> {
    if number.is_finite() {
        Ok(())
    } else {
        Err(Refusal::new("non-finite-double", key))
    }
}

fn convert_value(key: &str, value: &Value) -> Result<common::AnyValue, Refusal> {
    use common::any_value::Value as V;
    let inner = match value {
        Value::Bool(b) => V::BoolValue(*b),
        Value::I64(n) => V::IntValue(*n),
        Value::F64(n) => {
            finite(key, *n)?;
            V::DoubleValue(*n)
        }
        Value::String(s) => V::StringValue(s.as_str().to_owned()),
        Value::Array(array) => {
            let items: Vec<Value> = match array {
                Array::Bool(v) => v.iter().map(|x| Value::Bool(*x)).collect(),
                Array::I64(v) => v.iter().map(|x| Value::I64(*x)).collect(),
                Array::F64(v) => v.iter().map(|x| Value::F64(*x)).collect(),
                Array::String(v) => v.iter().map(|x| Value::String(x.clone())).collect(),
                _ => return Err(Refusal::new("unsupported-attribute", key)),
            };
            let values = items
                .iter()
                .map(|item| convert_value(key, item))
                .collect::<Result<Vec<_>, _>>()?;
            V::ArrayValue(common::ArrayValue { values })
        }
        _ => return Err(Refusal::new("unsupported-attribute", key)),
    };
    Ok(common::AnyValue { value: Some(inner) })
}

/// Converts attributes, refusing duplicates. `sentinel_policy` decides what a `sentinel.*` key
/// means in this position.
fn encode_attributes(
    attributes: &[KeyValue],
    reserved_allowed: bool,
) -> Result<Vec<common::KeyValue>, Refusal> {
    let mut seen = std::collections::HashSet::with_capacity(attributes.len());
    let mut out = Vec::with_capacity(attributes.len());
    for kv in attributes {
        let key = kv.key.as_str();
        if !seen.insert(key) {
            return Err(Refusal::new("duplicate-attribute", key));
        }
        if !reserved_allowed && is_sentinel(key) {
            return Err(Refusal::new("unknown-sentinel-attribute", key));
        }
        out.push(common::KeyValue {
            key: key.to_owned(),
            value: Some(convert_value(key, &kv.value)?),
        });
    }
    Ok(out)
}

#[derive(Default)]
struct SpanFields {
    event_id: String,
    parent_event_id: String,
    epoch: Option<u64>,
    number: Option<u64>,
    schema: String,
    filter_epoch: Option<u64>,
    sensitivity: String,
}

fn blank(text: &str) -> bool {
    text.trim().is_empty()
}

fn require_string(key: &str, value: Option<&common::AnyValue>) -> Result<String, Refusal> {
    match value.and_then(|v| v.value.as_ref()) {
        Some(common::any_value::Value::StringValue(s)) => Ok(s.clone()),
        _ => Err(Refusal::new("invalid-sentinel-attribute", key)),
    }
}

fn require_uint(key: &str, value: Option<&common::AnyValue>) -> Result<u64, Refusal> {
    match value.and_then(|v| v.value.as_ref()) {
        Some(common::any_value::Value::IntValue(n)) if *n >= 0 => Ok(n.unsigned_abs()),
        _ => Err(Refusal::new("invalid-sentinel-attribute", key)),
    }
}

const CAPABILITIES: [&str; 4] = [
    "SOURCE_CAPABILITY_OBSERVE_BEFORE_EFFECT",
    "SOURCE_CAPABILITY_CAUSAL_EDGES",
    "SOURCE_CAPABILITY_COMPLETENESS_SIGNALS",
    "SOURCE_CAPABILITY_BOUNDED_CLOCK_UNCERTAINTY",
];

fn reserved_fields(attributes: &[common::KeyValue]) -> Result<SpanFields, Refusal> {
    let mut fields = SpanFields::default();
    for kv in attributes {
        let key = kv.key.as_str();
        if !is_sentinel(key) {
            continue;
        }
        let value = kv.value.as_ref();
        match key {
            ATTRIBUTE_EVENT_ID => {
                fields.event_id = require_string(key, value)?;
                if blank(&fields.event_id) {
                    return Err(Refusal::new("invalid-event-id", key));
                }
            }
            ATTRIBUTE_PARENT_EVENT_ID => {
                fields.parent_event_id = require_string(key, value)?;
                if blank(&fields.parent_event_id) {
                    return Err(Refusal::new("invalid-parent-event-id", key));
                }
            }
            ATTRIBUTE_SEQUENCE_EPOCH => fields.epoch = Some(require_uint(key, value)?),
            ATTRIBUTE_SEQUENCE_NUMBER => fields.number = Some(require_uint(key, value)?),
            ATTRIBUTE_SCHEMA_VERSION => {
                fields.schema = require_string(key, value)?;
                if blank(&fields.schema) {
                    return Err(Refusal::new("invalid-schema-version", key));
                }
            }
            ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH => {
                fields.filter_epoch = Some(require_uint(key, value)?);
            }
            ATTRIBUTE_CLAIMED_SENSITIVITY => fields.sensitivity = require_string(key, value)?,
            ATTRIBUTE_CLAIMED_CAPABILITIES => {
                let Some(common::any_value::Value::ArrayValue(array)) =
                    value.and_then(|v| v.value.as_ref())
                else {
                    return Err(Refusal::new("invalid-capabilities", key));
                };
                for item in &array.values {
                    match &item.value {
                        Some(common::any_value::Value::StringValue(name))
                            if CAPABILITIES.contains(&name.as_str()) => {}
                        _ => return Err(Refusal::new("invalid-capabilities", key)),
                    }
                }
            }
            _ => return Err(Refusal::new("unknown-sentinel-attribute", key)),
        }
    }
    Ok(fields)
}

impl SpanFields {
    fn require(&self) -> Result<(), Refusal> {
        if self.event_id.is_empty() {
            return Err(Refusal::new("missing-event-id", ATTRIBUTE_EVENT_ID));
        }
        if self.epoch.is_none() {
            return Err(Refusal::new(
                "missing-sequence-epoch",
                ATTRIBUTE_SEQUENCE_EPOCH,
            ));
        }
        if self.number.is_none() {
            return Err(Refusal::new(
                "missing-sequence-number",
                ATTRIBUTE_SEQUENCE_NUMBER,
            ));
        }
        if self.schema.is_empty() {
            return Err(Refusal::new(
                "missing-schema-version",
                ATTRIBUTE_SCHEMA_VERSION,
            ));
        }
        if self.filter_epoch.is_none() {
            return Err(Refusal::new(
                "missing-filter-epoch",
                ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH,
            ));
        }
        match self.sensitivity.as_str() {
            "SENSITIVITY_PUBLIC"
            | "SENSITIVITY_INTERNAL"
            | "SENSITIVITY_CONFIDENTIAL"
            | "SENSITIVITY_RESTRICTED" => Ok(()),
            "" | "SENSITIVITY_UNSPECIFIED" => Err(Refusal::new(
                "missing-sensitivity",
                ATTRIBUTE_CLAIMED_SENSITIVITY,
            )),
            other => Err(Refusal::new("invalid-sensitivity", other)),
        }
    }
}

fn unix_nano(time: SystemTime) -> Option<u64> {
    u64::try_from(time.duration_since(UNIX_EPOCH).ok()?.as_nanos()).ok()
}

fn span_kind(kind: &SpanKind) -> i32 {
    match kind {
        SpanKind::Internal => 1,
        SpanKind::Server => 2,
        SpanKind::Client => 3,
        SpanKind::Producer => 4,
        SpanKind::Consumer => 5,
    }
}

fn encode_events(span: &SpanData) -> Result<Vec<trace::span::Event>, Refusal> {
    let mut events = Vec::with_capacity(span.events.len());
    for event in span.events.iter() {
        if event.dropped_attributes_count != 0 {
            return Err(Refusal::new(
                "dropped-event-attributes",
                event.name.as_ref(),
            ));
        }
        events.push(trace::span::Event {
            time_unix_nano: unix_nano(event.timestamp).unwrap_or(0),
            name: event.name.to_string(),
            attributes: encode_attributes(&event.attributes, false)?,
            dropped_attributes_count: 0,
        });
    }
    Ok(events)
}

fn encode_links(span: &SpanData) -> Result<Vec<trace::span::Link>, Refusal> {
    let mut links = Vec::with_capacity(span.links.len());
    for link in span.links.iter() {
        if link.dropped_attributes_count != 0 {
            return Err(Refusal::new("dropped-link-attributes", ""));
        }
        let encoded = encode_attributes(&link.attributes, true)?;
        let mut linked_event = false;
        for kv in &encoded {
            if is_sentinel(&kv.key) {
                if kv.key != ATTRIBUTE_EVENT_ID {
                    return Err(Refusal::new("unknown-sentinel-attribute", kv.key.clone()));
                }
                if blank(&require_string(&kv.key, kv.value.as_ref())?) {
                    return Err(Refusal::new("invalid-event-id", kv.key.clone()));
                }
                linked_event = true;
            }
        }
        if !linked_event {
            return Err(Refusal::new(
                "missing-link-event-id",
                link.span_context.span_id().to_string(),
            ));
        }
        links.push(trace::span::Link {
            trace_id: link.span_context.trace_id().to_bytes().to_vec(),
            span_id: link.span_context.span_id().to_bytes().to_vec(),
            trace_state: link.span_context.trace_state().header(),
            attributes: encoded,
            dropped_attributes_count: 0,
            flags: u32::from(link.span_context.trace_flags().to_u8()),
        });
    }
    Ok(links)
}

fn encode_span(
    span: &SpanData,
    resource: &Resource,
    options: ExportOptions,
) -> Result<trace::ResourceSpans, Refusal> {
    let name = span.name.as_ref();
    let start = unix_nano(span.start_time).ok_or_else(|| Refusal::new("span-start", name))?;
    let end = unix_nano(span.end_time).ok_or_else(|| Refusal::new("span-end", name))?;
    if end < start {
        return Err(Refusal::new("end-before-start", name));
    }
    if span.dropped_attributes_count != 0 {
        return Err(Refusal::new("dropped-attributes", name));
    }
    if span.links.dropped_count != 0 {
        return Err(Refusal::new("dropped-links", name));
    }
    if span.events.dropped_count != 0 {
        return Err(Refusal::new("dropped-events", name));
    }
    let attributes = encode_attributes(&span.attributes, true)?;
    let fields = reserved_fields(&attributes)?;

    let events = encode_events(span)?;
    let links = encode_links(span)?;

    let has_parent = span.parent_span_id != SpanId::INVALID;
    if has_parent
        && fields.parent_event_id.is_empty()
        && !(options.allow_unattributed_remote_parent && span.parent_span_is_remote)
    {
        return Err(Refusal::new(
            "missing-parent-event-id",
            span.parent_span_id.to_string(),
        ));
    }
    fields.require()?;
    // Sentinel refuses a span that names a parent span id but no parent Event id, so an
    // unattributed remote parent leaves the span a root on the wire. The caller's span id is
    // not Sentinel's to use.
    let parent_span_id =
        if has_parent && (!fields.parent_event_id.is_empty() || !span.parent_span_is_remote) {
            span.parent_span_id.to_bytes().to_vec()
        } else {
            Vec::new()
        };

    let mut resource_attributes = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (key, value) in resource {
        if !seen.insert(key.as_str()) {
            return Err(Refusal::new("duplicate-attribute", key.as_str()));
        }
        resource_attributes.push(common::KeyValue {
            key: key.as_str().to_owned(),
            value: Some(convert_value(key.as_str(), value)?),
        });
    }
    let scope = &span.instrumentation_scope;
    let scope_attributes =
        encode_attributes(&scope.attributes().cloned().collect::<Vec<_>>(), true)?;
    let scope_message =
        (!scope.name().is_empty() || scope.version().is_some() || !scope_attributes.is_empty())
            .then(|| common::InstrumentationScope {
                name: scope.name().to_owned(),
                version: scope.version().unwrap_or_default().to_owned(),
                attributes: scope_attributes,
                dropped_attributes_count: 0,
            });

    let context = &span.span_context;
    Ok(trace::ResourceSpans {
        resource: Some(tp::resource::v1::Resource {
            attributes: resource_attributes,
            dropped_attributes_count: 0,
        }),
        scope_spans: vec![trace::ScopeSpans {
            scope: scope_message,
            spans: vec![trace::Span {
                trace_id: context.trace_id().to_bytes().to_vec(),
                span_id: context.span_id().to_bytes().to_vec(),
                trace_state: context.trace_state().header(),
                parent_span_id,
                flags: u32::from(context.trace_flags().to_u8()),
                name: name.to_owned(),
                kind: span_kind(&span.span_kind),
                start_time_unix_nano: start,
                end_time_unix_nano: end,
                attributes,
                dropped_attributes_count: 0,
                events,
                dropped_events_count: 0,
                links,
                dropped_links_count: 0,
                status: None,
            }],
            schema_url: String::new(),
        }],
        schema_url: resource.schema_url().unwrap_or_default().to_owned(),
    })
}

/// Encodes ended spans as one uncompressed `ExportTraceServiceRequest`.
///
/// A span that drops attributes, links or events, carries a non-finite double, or would use a
/// span id as a causal predecessor is refused, and nothing is encoded. Required contract
/// attributes are `sentinel.event.id`, `sentinel.sequence.epoch`, `sentinel.sequence.number`,
/// `sentinel.schema.version`, `sentinel.acknowledged_filter_epoch` and a
/// `sentinel.claimed_sensitivity` proto enum name other than `UNSPECIFIED`. An empty slice
/// encodes to no bytes.
pub fn build_trace_export(
    spans: &[SpanData],
    resource: &Resource,
    options: ExportOptions,
) -> Result<Vec<u8>, Refusal> {
    if spans.is_empty() {
        return Ok(Vec::new());
    }
    let resource_spans = spans
        .iter()
        .map(|span| encode_span(span, resource, options))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(tp::collector::trace::v1::ExportTraceServiceRequest { resource_spans }.encode_to_vec())
}

/// One Event as Sentinel reads it off a trace export.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedEvent {
    /// `sentinel.event.id`.
    pub id: String,
    /// The span name, which is the Event kind.
    pub kind: String,
    /// `sentinel.sequence.epoch`.
    pub sequence_epoch: u64,
    /// `sentinel.sequence.number`.
    pub sequence_number: u64,
    /// Causal predecessor Event ids: the parent Event id, then each link's Event id.
    pub predecessors: Vec<String>,
}

/// Decodes and validates a trace export the way Sentinel's receiver does, returning one
/// [`ExportedEvent`] per span. Any contract violation refuses the whole export.
pub fn decode_trace_export(body: &[u8]) -> Result<Vec<ExportedEvent>, Refusal> {
    let request = tp::collector::trace::v1::ExportTraceServiceRequest::decode(body)
        .map_err(|e| Refusal::new("malformed-protobuf", e.to_string()))?;
    let mut events = Vec::new();
    for resource in &request.resource_spans {
        for scope in &resource.scope_spans {
            for span in &scope.spans {
                let fields = reserved_fields(&span.attributes)?;
                fields.require()?;
                if !span.parent_span_id.is_empty() && fields.parent_event_id.is_empty() {
                    return Err(Refusal::new("missing-parent-event-id", ""));
                }
                for event in &span.events {
                    if event.attributes.iter().any(|kv| is_sentinel(&kv.key)) {
                        return Err(Refusal::new(
                            "unknown-sentinel-attribute",
                            event.name.clone(),
                        ));
                    }
                }
                let mut predecessors = Vec::new();
                if !fields.parent_event_id.is_empty() {
                    predecessors.push(fields.parent_event_id.clone());
                }
                for link in &span.links {
                    let id = link
                        .attributes
                        .iter()
                        .find(|kv| kv.key == ATTRIBUTE_EVENT_ID)
                        .map(|kv| require_string(&kv.key, kv.value.as_ref()))
                        .transpose()?
                        .filter(|id| !blank(id))
                        .ok_or_else(|| Refusal::new("missing-link-event-id", ""))?;
                    predecessors.push(id);
                }
                events.push(ExportedEvent {
                    id: fields.event_id,
                    kind: span.name.clone(),
                    sequence_epoch: fields.epoch.unwrap_or_default(),
                    sequence_number: fields.number.unwrap_or_default(),
                    predecessors,
                });
            }
        }
    }
    Ok(events)
}

/// Encodes one producer completeness signal as an OTLP log export. The body is the signal's
/// protobuf; `sentinel.payload.type` is `sentinel.model.v1.ProducerCompletenessSignal` and
/// `sentinel.source_handle` is the deployment handle also sent as `x-sentinel-source-handle`.
pub fn encode_completeness(
    signal: &ProducerCompletenessSignal,
    source_handle: &str,
) -> Result<Vec<u8>, Refusal> {
    if blank(source_handle) {
        return Err(Refusal::new("missing-source-handle", ""));
    }
    let log_kv = |key: &str, text: &str| lp::common::v1::KeyValue {
        key: key.to_owned(),
        value: Some(lp::common::v1::AnyValue {
            value: Some(lp::common::v1::any_value::Value::StringValue(
                text.to_owned(),
            )),
        }),
    };
    let record = lp::logs::v1::LogRecord {
        body: Some(lp::common::v1::AnyValue {
            value: Some(lp::common::v1::any_value::Value::BytesValue(
                signal.encode_to_vec(),
            )),
        }),
        attributes: vec![
            log_kv(ATTRIBUTE_PAYLOAD_TYPE, PAYLOAD_COMPLETENESS),
            log_kv(ATTRIBUTE_SOURCE_HANDLE, source_handle),
        ],
        ..lp::logs::v1::LogRecord::default()
    };
    Ok(lp::collector::logs::v1::ExportLogsServiceRequest {
        resource_logs: vec![lp::logs::v1::ResourceLogs {
            scope_logs: vec![lp::logs::v1::ScopeLogs {
                log_records: vec![record],
                ..lp::logs::v1::ScopeLogs::default()
            }],
            ..lp::logs::v1::ResourceLogs::default()
        }],
    }
    .encode_to_vec())
}

/// `ExportTraceServiceResponse.partial_success`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PartialSuccess {
    /// Spans Sentinel counted as rejected: conflicts, admission refusals and Events above a
    /// closed boundary.
    pub rejected_spans: i64,
    /// `error_message`; a duplicate is reported with zero rejected spans and a message.
    pub error_message: String,
}

/// Reads `partial_success` from an OTLP trace export response body. An empty body, or one
/// without `partial_success`, rejects nothing. An export succeeded only on HTTP 2xx with zero
/// rejected spans, so an error here (an undecodable body, or a negative count) is a failure.
pub fn partial_success(body: &[u8]) -> Result<PartialSuccess, Refusal> {
    let response = tp::collector::trace::v1::ExportTraceServiceResponse::decode(body)
        .map_err(|e| Refusal::new("undecodable-response", e.to_string()))?;
    let success = response.partial_success.unwrap_or_default();
    if success.rejected_spans < 0 {
        return Err(Refusal::new(
            "negative-rejected-spans",
            success.rejected_spans.to_string(),
        ));
    }
    Ok(PartialSuccess {
        rejected_spans: success.rejected_spans,
        error_message: success.error_message,
    })
}

/// Decodes one completeness log export into its source handle and signal: the inverse of
/// [`encode_completeness`], for a receiver or a test double standing in for Sentinel.
pub fn decode_completeness(body: &[u8]) -> Result<(String, ProducerCompletenessSignal), Refusal> {
    let request = lp::collector::logs::v1::ExportLogsServiceRequest::decode(body)
        .map_err(|e| Refusal::new("malformed-protobuf", e.to_string()))?;
    let [resource] = request.resource_logs.as_slice() else {
        return Err(Refusal::new("log-shape", "one resource expected"));
    };
    let [scope] = resource.scope_logs.as_slice() else {
        return Err(Refusal::new("log-shape", "one scope expected"));
    };
    let [record] = scope.log_records.as_slice() else {
        return Err(Refusal::new("log-shape", "one record expected"));
    };
    let text = |key: &str| {
        record
            .attributes
            .iter()
            .find(|kv| kv.key == key)
            .and_then(|kv| match kv.value.as_ref()?.value.as_ref()? {
                lp::common::v1::any_value::Value::StringValue(s) => Some(s.clone()),
                _ => None,
            })
    };
    if text(ATTRIBUTE_PAYLOAD_TYPE).as_deref() != Some(PAYLOAD_COMPLETENESS) {
        return Err(Refusal::new("unexpected-payload-type", ""));
    }
    let handle =
        text(ATTRIBUTE_SOURCE_HANDLE).ok_or_else(|| Refusal::new("missing-source-handle", ""))?;
    let Some(lp::common::v1::any_value::Value::BytesValue(raw)) =
        record.body.as_ref().and_then(|b| b.value.as_ref())
    else {
        return Err(Refusal::new("non-bytes-body", ""));
    };
    let signal = ProducerCompletenessSignal::decode(raw.as_slice())
        .map_err(|e| Refusal::new("malformed-protobuf", e.to_string()))?;
    Ok((handle, signal))
}
