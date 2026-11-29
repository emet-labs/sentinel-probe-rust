//! The `OpenTelemetry` span processor that makes a service a Probe.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry::trace::{Span as _, SpanId, TraceContextExt as _};
use opentelemetry::{Context, KeyValue, Value};
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::trace::{Span, SpanData, SpanProcessor};
use opentelemetry_sdk::Resource;

use crate::error::Refusal;
use crate::exporter::{AsyncExporter, ExportErrorKind, ExporterOptions};
use crate::filter::apply_filter;
use crate::filter_store::FilterStore;
use crate::keys::{
    ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH, ATTRIBUTE_CLAIMED_SENSITIVITY, ATTRIBUTE_EVENT_ID,
    ATTRIBUTE_PARENT_EVENT_ID, ATTRIBUTE_SCHEMA_VERSION, ATTRIBUTE_SEQUENCE_EPOCH,
    ATTRIBUTE_SEQUENCE_NUMBER,
};
use crate::model::ProducerEvent;
use crate::propagation::ParentEventId;
use crate::sequence::{lock, SequenceAllocator, Slot, SEQUENCE_MAX};
use crate::transport::{HttpTransport, Transport};

/// The host-owned reserved attributes the processor stamps when a span starts, so a service
/// does not repeat that code per span. It never overwrites an attribute the host set.
///
/// - `sentinel.event.id`: `<source_handle>:<uuid>`, unless the span already carries one;
/// - `sentinel.parent.event.id`: the Event id of the parent span in this process, or the id a
///   remote caller sent (see [`ParentEventId`]), unless the span already carries one;
/// - `sentinel.schema.version`, `sentinel.acknowledged_filter_epoch` (the held Filter epoch,
///   else 0) and `sentinel.claimed_sensitivity`, unless set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostStamp {
    /// Prefixes generated Event ids.
    pub source_handle: String,
    /// `sentinel.schema.version`, the contract the Events conform to.
    pub schema_version: String,
    /// A proto enum name such as `SENSITIVITY_INTERNAL` (the default when empty).
    pub claimed_sensitivity: String,
}

/// How many in-process Event ids the stamper remembers for parent lookup.
const ID_MAP_CAPACITY: usize = 8192;

#[derive(Default)]
struct IdMap {
    ids: HashMap<SpanId, String>,
    order: VecDeque<SpanId>,
}

impl IdMap {
    fn put(&mut self, span: SpanId, id: String) {
        if self.ids.insert(span, id).is_none() {
            self.order.push_back(span);
            while self.order.len() > ID_MAP_CAPACITY {
                if let Some(old) = self.order.pop_front() {
                    self.ids.remove(&old);
                }
            }
        }
    }
}

/// The Event ids the processor stamped on recent spans, looked up by span. Cheap to clone; it
/// outlives the processor, which the tracer provider owns.
///
/// This is how a service learns the Event id of the span it is in, to send it downstream with
/// [`inject_parent_event_id`](crate::inject_parent_event_id). It holds only ids the processor
/// generated or saw on a [`HostStamp`]ed span, and forgets the oldest past a fixed capacity.
#[derive(Clone, Default)]
pub struct EventIds {
    inner: Arc<Mutex<IdMap>>,
}

impl fmt::Debug for EventIds {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventIds").finish_non_exhaustive()
    }
}

impl EventIds {
    /// The Event id of the span `cx` carries, if the processor stamped one.
    #[must_use]
    pub fn of(&self, cx: &Context) -> Option<String> {
        let span = cx.span().span_context().span_id();
        (span != SpanId::INVALID)
            .then(|| lock(&self.inner).ids.get(&span).cloned())
            .flatten()
    }
}

/// Builds a [`ProbeSpanProcessor`].
#[must_use]
pub struct ProbeSpanProcessorBuilder {
    endpoint: String,
    source_handle: String,
    bearer_token: Option<String>,
    transport: Option<Arc<dyn Transport>>,
    sequence: Option<Arc<SequenceAllocator>>,
    filter_store: Option<Arc<FilterStore>>,
    apply_filter: bool,
    stamp: Option<HostStamp>,
    options: ExporterOptions,
}

impl ProbeSpanProcessorBuilder {
    /// The source's allocator: each span gets `sentinel.sequence.epoch` and
    /// `sentinel.sequence.number` when it starts (unless it already carries both) and the
    /// exporter marks the slot from Sentinel's answer.
    pub fn sequence(mut self, sequence: Arc<SequenceAllocator>) -> Self {
        self.sequence = Some(sequence);
        self
    }

    /// Applies the held Event Filter on the span path: an Event no Specification selects is
    /// not exported and its slot is marked filtered.
    pub fn filter_store(mut self, store: Arc<FilterStore>) -> Self {
        self.filter_store = Some(store);
        self.apply_filter = true;
        self
    }

    /// Reads the held Filter's epoch for `sentinel.acknowledged_filter_epoch` but never drops a
    /// span because of it: every span is exported. Use it while the Event kinds the Filter names
    /// are not the span names this service emits.
    pub fn acknowledge_filter(mut self, store: Arc<FilterStore>) -> Self {
        self.filter_store = Some(store);
        self.apply_filter = false;
        self
    }

    /// Stamps the host-owned reserved attributes at span start.
    pub fn host_stamp(mut self, stamp: HostStamp) -> Self {
        self.stamp = Some(stamp);
        self
    }

    /// Exporter tuning: queue, retry, contract relaxations such as
    /// `allow_unattributed_remote_parent`, and the error callback.
    pub fn options(mut self, options: ExporterOptions) -> Self {
        self.options = options;
        self
    }

    /// The client credential this Probe presents as `Authorization: Bearer` when Sentinel
    /// requires API authentication (`SENTINEL_API_TOKENS_FILE`, #457). Omit it for a loopback
    /// Sentinel without a token file. A blank or non-`b64token` value is refused by
    /// [`build`](Self::build), and so is a token beside a custom
    /// [`transport`](Self::transport), which would never present it.
    pub fn bearer_token(mut self, token: impl Into<String>) -> Self {
        self.bearer_token = Some(token.into());
        self
    }

    /// Replaces the HTTP transport (tests, custom proxies). A custom transport carries its
    /// own credential, for example [`HttpTransport::with_bearer_token`].
    pub fn transport(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }

    /// Builds the processor and starts its exporter thread.
    ///
    /// # Errors
    ///
    /// A [`Refusal`] for a blank source handle, a non-HTTP endpoint, an invalid bearer token,
    /// or a bearer token beside a custom transport (`bearer-token-unused`).
    pub fn build(self) -> Result<ProbeSpanProcessor, Refusal> {
        if self.source_handle.trim().is_empty() {
            return Err(Refusal::new("missing-source-handle", ""));
        }
        let transport = match (self.transport, self.bearer_token) {
            (Some(_), Some(_)) => {
                return Err(Refusal::new(
                    "bearer-token-unused",
                    "a custom transport never presents bearer_token",
                ))
            }
            (Some(transport), None) => transport,
            (None, token) => {
                let mut http = HttpTransport::new(&self.endpoint, self.options.request_timeout)?;
                if let Some(token) = token {
                    http = http.with_bearer_token(&token)?;
                }
                Arc::new(http)
            }
        };
        let exporter = AsyncExporter::new(
            transport,
            self.source_handle,
            Resource::builder_empty().build(),
            self.sequence.clone(),
            self.options,
        );
        Ok(ProbeSpanProcessor {
            exporter: Arc::new(exporter),
            sequence: self.sequence,
            filter_store: self.filter_store,
            apply_filter: self.apply_filter,
            stamp: self.stamp.map(|mut stamp| {
                if stamp.claimed_sensitivity.is_empty() {
                    "SENSITIVITY_INTERNAL".clone_into(&mut stamp.claimed_sensitivity);
                }
                stamp
            }),
            ids: EventIds::default(),
        })
    }
}

/// A `SpanProcessor` that turns ended spans into Sentinel Events.
///
/// Register it on the tracer provider (`SdkTracerProvider::builder().with_span_processor`).
/// `Span::end` never waits on Sentinel and never panics: spans go to a bounded queue drained
/// by a background thread, and every hook absorbs panics and reports through the exporter's
/// `on_error` callback. Call [`ProbeSpanProcessor::exporter`]`.shutdown(..)` (or the
/// provider's shutdown) before the final completeness heartbeat, so the heartbeat declares
/// what was actually exported.
pub struct ProbeSpanProcessor {
    exporter: Arc<AsyncExporter>,
    sequence: Option<Arc<SequenceAllocator>>,
    filter_store: Option<Arc<FilterStore>>,
    apply_filter: bool,
    stamp: Option<HostStamp>,
    ids: EventIds,
}

impl fmt::Debug for ProbeSpanProcessor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProbeSpanProcessor")
            .field("exporter", &self.exporter)
            .finish_non_exhaustive()
    }
}

fn new_event_id(handle: &str) -> String {
    let mut bits = fastrand::u128(..);
    bits = (bits & !(0xF_u128 << 76)) | (0x4_u128 << 76); // version 4
    bits = (bits & !(0x3_u128 << 62)) | (0x2_u128 << 62); // RFC 4122 variant
    let hex = format!("{bits:032x}");
    format!(
        "{handle}:{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

fn text_attribute<'a>(attributes: &'a [KeyValue], key: &str) -> Option<&'a str> {
    attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match &kv.value {
            Value::String(s) => Some(s.as_str()),
            _ => None,
        })
}

fn to_attribute(value: u64) -> i64 {
    i64::try_from(value.min(SEQUENCE_MAX)).unwrap_or(i64::MAX)
}

impl ProbeSpanProcessor {
    /// Starts a builder for a Probe that exports to the Sentinel base URL `endpoint` (for
    /// example `http://sentinel-live:8080`) as `source_handle`.
    pub fn builder(
        endpoint: impl Into<String>,
        source_handle: impl Into<String>,
    ) -> ProbeSpanProcessorBuilder {
        ProbeSpanProcessorBuilder {
            endpoint: endpoint.into(),
            source_handle: source_handle.into(),
            bearer_token: None,
            transport: None,
            sequence: None,
            filter_store: None,
            apply_filter: false,
            stamp: None,
            options: ExporterOptions::default(),
        }
    }

    /// The Event ids this processor stamps, for cross-service propagation. Take it before the
    /// processor moves into the tracer provider.
    #[must_use]
    pub fn event_ids(&self) -> EventIds {
        self.ids.clone()
    }

    /// The exporter, for `flush`, `shutdown` and `stats`.
    #[must_use]
    pub fn exporter(&self) -> &Arc<AsyncExporter> {
        &self.exporter
    }

    fn start(&self, span: &mut Span, cx: &Context) {
        // C1: the hook entry is counted first, before the recording check, the host-reserved
        // check and allocation.
        if let Some(sequence) = &self.sequence {
            sequence.note_attempt();
        }
        // Not recording (sampled out): the span exports nothing, so it takes no slot.
        let Some(data) = span.exported_data() else {
            return;
        };
        let attributes = &data.attributes;
        let has = |key: &str| attributes.iter().any(|kv| kv.key.as_str() == key);
        let mut set: Vec<KeyValue> = Vec::new();
        if let Some(stamp) = &self.stamp {
            let own_id = text_attribute(attributes, ATTRIBUTE_EVENT_ID).map_or_else(
                || {
                    let id = new_event_id(&stamp.source_handle);
                    set.push(KeyValue::new(ATTRIBUTE_EVENT_ID, id.clone()));
                    id
                },
                str::to_owned,
            );
            if !has(ATTRIBUTE_PARENT_EVENT_ID) {
                let parent = cx.span().span_context().span_id();
                let local = (parent != SpanId::INVALID)
                    .then(|| lock(&self.ids.inner).ids.get(&parent).cloned())
                    .flatten();
                if let Some(id) = local.or_else(|| ParentEventId::current(cx)) {
                    set.push(KeyValue::new(ATTRIBUTE_PARENT_EVENT_ID, id));
                }
            }
            if !has(ATTRIBUTE_SCHEMA_VERSION) {
                set.push(KeyValue::new(
                    ATTRIBUTE_SCHEMA_VERSION,
                    stamp.schema_version.clone(),
                ));
            }
            if !has(ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH) {
                let epoch = self
                    .filter_store
                    .as_ref()
                    .and_then(|s| s.epoch())
                    .unwrap_or(0);
                set.push(KeyValue::new(
                    ATTRIBUTE_ACKNOWLEDGED_FILTER_EPOCH,
                    to_attribute(epoch),
                ));
            }
            if !has(ATTRIBUTE_CLAIMED_SENSITIVITY) {
                set.push(KeyValue::new(
                    ATTRIBUTE_CLAIMED_SENSITIVITY,
                    stamp.claimed_sensitivity.clone(),
                ));
            }
            lock(&self.ids.inner).put(data.span_context.span_id(), own_id);
        }
        if let Some(sequence) = &self.sequence {
            if !(has(ATTRIBUTE_SEQUENCE_EPOCH) && has(ATTRIBUTE_SEQUENCE_NUMBER)) {
                match sequence.allocate() {
                    Ok(Slot { epoch, number }) => {
                        set.push(KeyValue::new(ATTRIBUTE_SEQUENCE_EPOCH, to_attribute(epoch)));
                        set.push(KeyValue::new(
                            ATTRIBUTE_SEQUENCE_NUMBER,
                            to_attribute(number),
                        ));
                    }
                    Err(error) => self.report(ExportErrorKind::Failed, &error.to_string()),
                }
            }
        }
        for kv in set {
            span.set_attribute(kv);
        }
    }

    fn end(&self, span: SpanData) {
        if let (true, Some(store), Some(sequence)) =
            (self.apply_filter, &self.filter_store, &self.sequence)
        {
            if let Some(filter) = store.get() {
                let event = ProducerEvent {
                    kind: span.name.to_string(),
                    ..ProducerEvent::default()
                };
                if apply_filter(&event, &filter).is_none() {
                    let epoch = text_epoch(&span.attributes, ATTRIBUTE_SEQUENCE_EPOCH);
                    let number = text_epoch(&span.attributes, ATTRIBUTE_SEQUENCE_NUMBER);
                    if let (Some(epoch), Some(number)) = (epoch, number) {
                        sequence.mark_filtered(Slot { epoch, number }, filter.epoch.unwrap_or(0));
                    }
                    return;
                }
            }
        }
        self.exporter.submit(span);
    }

    fn report(&self, kind: ExportErrorKind, detail: &str) {
        // Reuse the exporter's callback path so the host sees one stream of errors.
        self.exporter.report_external(kind, detail);
    }
}

fn text_epoch(attributes: &[KeyValue], key: &str) -> Option<u64> {
    attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .and_then(|kv| match kv.value {
            Value::I64(n) => u64::try_from(n).ok(),
            _ => None,
        })
}

impl SpanProcessor for ProbeSpanProcessor {
    fn on_start(&self, span: &mut Span, cx: &Context) {
        if catch_unwind(AssertUnwindSafe(|| self.start(span, cx))).is_err() {
            self.report(ExportErrorKind::Panicked, "span start hook panic absorbed");
        }
    }

    fn on_end(&self, span: SpanData) {
        if catch_unwind(AssertUnwindSafe(|| self.end(span))).is_err() {
            self.report(ExportErrorKind::Panicked, "span end hook panic absorbed");
        }
    }

    fn force_flush(&self) -> OTelSdkResult {
        let timeout = Duration::from_secs(5);
        if self.exporter.flush(timeout) {
            Ok(())
        } else {
            Err(OTelSdkError::Timeout(timeout))
        }
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        if self.exporter.shutdown(timeout) {
            Ok(())
        } else {
            Err(OTelSdkError::Timeout(timeout))
        }
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.exporter.set_resource(resource.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn event_ids_are_handle_prefixed_uuid_v4() {
        let id = new_event_id("shop-inventory");
        let (handle, uuid) = id.split_once(':').unwrap();
        assert_eq!(handle, "shop-inventory");
        let parts: Vec<&str> = uuid.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [8, 4, 4, 4, 12]
        );
        assert!(parts[2].starts_with('4'));
        assert!("89ab".contains(&parts[3][..1]));
        assert_ne!(id, new_event_id("shop-inventory"));
    }
}
