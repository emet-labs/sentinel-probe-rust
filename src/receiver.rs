//! The Event Filter receiver: `POST /v1/logs` on a bindable address.

use std::io::Read;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use prost::Message;

use crate::error::Refusal;
use crate::filter_store::FilterStore;
use crate::keys::{
    ATTRIBUTE_PAYLOAD_TYPE, ATTRIBUTE_REQUEST_ID, PAYLOAD_DECIDE_RESPONSE, PAYLOAD_EVENT_FILTER,
    PAYLOAD_VERDICT,
};
use crate::model::{EventFilter, Verdict};
use crate::probe::DecideResponse;
use crate::proto::otlp_logs::opentelemetry::proto as lp;
use crate::sequence::lock;

use lp::common::v1 as common;

/// The default bind address: loopback, ephemeral port.
pub const DEFAULT_RECEIVER_ADDR: &str = "127.0.0.1:0";

const MAX_BODY_BYTES: u64 = 8 * 1024 * 1024;

/// Everything one OTLP log export addressed to the Probe carried. Completeness is not
/// inbound. An empty export is zero messages, not a pass.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Inbound {
    /// Verdicts Sentinel pushed.
    pub verdicts: Vec<Verdict>,
    /// Event Filters Sentinel pushed.
    pub filters: Vec<EventFilter>,
    /// Decision answers.
    pub decisions: Vec<DecideResponse>,
}

fn reject_non_finite(value: Option<&common::AnyValue>) -> Result<(), Refusal> {
    use common::any_value::Value;
    match value.and_then(|v| v.value.as_ref()) {
        Some(Value::DoubleValue(n)) if !n.is_finite() => Err(Refusal::new("non-finite-double", "")),
        Some(Value::ArrayValue(array)) => array
            .values
            .iter()
            .try_for_each(|v| reject_non_finite(Some(v))),
        Some(Value::KvlistValue(list)) => list
            .values
            .iter()
            .try_for_each(|kv| reject_non_finite(kv.value.as_ref())),
        _ => Ok(()),
    }
}

fn carried(dropped: u32, attributes: &[common::KeyValue]) -> Result<(), Refusal> {
    if dropped != 0 {
        return Err(Refusal::new("dropped-attributes", "resource or scope"));
    }
    attributes
        .iter()
        .try_for_each(|kv| reject_non_finite(kv.value.as_ref()))
}

fn record_attributes(attributes: &[common::KeyValue]) -> Result<(String, String), Refusal> {
    let (mut payload, mut request) = (String::new(), String::new());
    let mut seen = std::collections::HashSet::new();
    for kv in attributes {
        if !seen.insert(kv.key.as_str()) {
            return Err(Refusal::new("duplicate-attribute", kv.key.clone()));
        }
        reject_non_finite(kv.value.as_ref())?;
        if !kv.key.starts_with("sentinel.") {
            continue;
        }
        let Some(common::any_value::Value::StringValue(text)) =
            kv.value.as_ref().and_then(|v| v.value.as_ref())
        else {
            return Err(Refusal::new("invalid-sentinel-attribute", kv.key.clone()));
        };
        match kv.key.as_str() {
            ATTRIBUTE_PAYLOAD_TYPE => payload.clone_from(text),
            ATTRIBUTE_REQUEST_ID => request.clone_from(text),
            _ => return Err(Refusal::new("unknown-sentinel-attribute", kv.key.clone())),
        }
    }
    Ok((payload, request))
}

fn decode_decision(raw: &[u8], request_id: &str) -> Result<DecideResponse, Refusal> {
    let decision = DecideResponse::decode(raw)
        .map_err(|e| Refusal::new("malformed-protobuf", e.to_string()))?;
    if decision.request_id.trim().is_empty() {
        return Err(Refusal::new("empty-request-id", ""));
    }
    if request_id.is_empty() {
        return Err(Refusal::new("missing-request-id", ATTRIBUTE_REQUEST_ID));
    }
    if request_id != decision.request_id {
        return Err(Refusal::new("request-id-mismatch", request_id));
    }
    Ok(decision)
}

/// Decodes an uncompressed `ExportLogsServiceRequest` into Verdicts, Event Filters and
/// decision answers. A non-bytes body, a payload type other than those three, any other
/// `sentinel.*` attribute, or a malformed payload rejects the whole export and returns nothing.
pub fn decode_inbound_logs(body: &[u8]) -> Result<Inbound, Refusal> {
    let mut inbound = Inbound::default();
    if body.is_empty() {
        return Ok(inbound);
    }
    let request = lp::collector::logs::v1::ExportLogsServiceRequest::decode(body)
        .map_err(|e| Refusal::new("malformed-protobuf", e.to_string()))?;
    for resource in &request.resource_logs {
        if let Some(r) = &resource.resource {
            carried(r.dropped_attributes_count, &r.attributes)?;
        }
        for scope in &resource.scope_logs {
            if let Some(s) = &scope.scope {
                carried(s.dropped_attributes_count, &s.attributes)?;
            }
            for record in &scope.log_records {
                if record.dropped_attributes_count != 0 {
                    return Err(Refusal::new("dropped-attributes", "log record"));
                }
                let (payload, request_id) = record_attributes(&record.attributes)?;
                let Some(common::any_value::Value::BytesValue(raw)) =
                    record.body.as_ref().and_then(|b| b.value.as_ref())
                else {
                    return Err(Refusal::new("non-bytes-body", ""));
                };
                match payload.as_str() {
                    PAYLOAD_VERDICT | PAYLOAD_EVENT_FILTER if !request_id.is_empty() => {
                        return Err(Refusal::new("unexpected-request-id", payload));
                    }
                    PAYLOAD_VERDICT => inbound.verdicts.push(
                        Verdict::decode(raw.as_slice())
                            .map_err(|e| Refusal::new("malformed-protobuf", e.to_string()))?,
                    ),
                    PAYLOAD_EVENT_FILTER => inbound.filters.push(
                        EventFilter::decode(raw.as_slice())
                            .map_err(|e| Refusal::new("malformed-protobuf", e.to_string()))?,
                    ),
                    PAYLOAD_DECIDE_RESPONSE => {
                        inbound.decisions.push(decode_decision(raw, &request_id)?);
                    }
                    "" => return Err(Refusal::new("missing-payload-type", ATTRIBUTE_PAYLOAD_TYPE)),
                    other => return Err(Refusal::new("unexpected-payload-type", other)),
                }
            }
        }
    }
    Ok(inbound)
}

type VerdictFn = Arc<dyn Fn(Verdict) + Send + Sync>;
type DecisionFn = Arc<dyn Fn(DecideResponse) + Send + Sync>;

/// Configuration of a [`LogReceiver`].
#[derive(Clone)]
pub struct ReceiverOptions {
    /// Address to bind. Default [`DEFAULT_RECEIVER_ADDR`]. A containerised Probe binds
    /// `0.0.0.0:4319` so Sentinel can push Event Filters to the `probe_log_url` in its
    /// source registry.
    pub addr: String,
    /// Where pushed Event Filters go. The epoch order of [`FilterStore::set`] applies, so a
    /// reordered or replayed push never downgrades the held Filter.
    pub filter_store: Arc<FilterStore>,
    /// Called for each pushed Verdict.
    pub on_verdict: Option<VerdictFn>,
    /// Called for each decision answer (blocking enforcement is outside this SDK).
    pub on_decision: Option<DecisionFn>,
}

impl ReceiverOptions {
    /// Options that deliver Filters to `filter_store` on the default loopback address.
    #[must_use]
    pub fn new(filter_store: Arc<FilterStore>) -> Self {
        Self {
            addr: DEFAULT_RECEIVER_ADDR.to_owned(),
            filter_store,
            on_verdict: None,
            on_decision: None,
        }
    }
}

impl std::fmt::Debug for ReceiverOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceiverOptions")
            .field("addr", &self.addr)
            .finish_non_exhaustive()
    }
}

/// An OTLP/HTTP log receiver: `POST /v1/logs` with `application/x-protobuf`.
#[derive(Debug)]
pub struct LogReceiver {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl LogReceiver {
    /// Binds and starts serving on a background thread.
    pub fn start(options: ReceiverOptions) -> Result<Self, Refusal> {
        let server = tiny_http::Server::http(options.addr.as_str())
            .map_err(|e| Refusal::new("receiver-bind", e.to_string()))?;
        let addr = server
            .server_addr()
            .to_ip()
            .ok_or_else(|| Refusal::new("receiver-bind", "not an IP listener"))?;
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("sentinel-log-receiver".to_owned())
            .spawn(move || {
                while !flag.load(Ordering::Acquire) {
                    match server.recv_timeout(Duration::from_millis(50)) {
                        Ok(Some(request)) => handle(request, &options),
                        Ok(None) => {}
                        Err(_) => return,
                    }
                }
            })
            .map_err(|e| Refusal::new("receiver-thread", e.to_string()))?;
        Ok(Self {
            addr,
            stop,
            thread: Mutex::new(Some(thread)),
        })
    }

    /// The bound address (the real port when `addr` asked for an ephemeral one).
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// The URL to register as `probe_log_url`, for example `http://127.0.0.1:4319/v1/logs`.
    #[must_use]
    pub fn url(&self) -> String {
        format!("http://{}/v1/logs", self.addr)
    }

    /// Stops serving and waits for the thread.
    pub fn shutdown(&self) {
        self.stop.store(true, Ordering::Release);
        if let Some(handle) = lock(&self.thread).take() {
            let _ = handle.join();
        }
    }
}

impl Drop for LogReceiver {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn header<'a>(request: &'a tiny_http::Request, name: &str) -> Option<&'a str> {
    request
        .headers()
        .iter()
        .find(|h| h.field.as_str().as_str().eq_ignore_ascii_case(name))
        .map(|h| h.value.as_str())
}

fn handle(mut request: tiny_http::Request, options: &ReceiverOptions) {
    let respond = |request: tiny_http::Request, code: u16, text: &str| {
        let _ = request.respond(tiny_http::Response::from_string(text).with_status_code(code));
    };
    if request.url().split('?').next() != Some("/v1/logs")
        || request.method() != &tiny_http::Method::Post
    {
        return respond(request, 404, "not found");
    }
    let media = header(&request, "content-type").map(|v| {
        v.split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase()
    });
    if media.as_deref() != Some("application/x-protobuf") {
        return respond(request, 415, "OTLP/HTTP requires application/x-protobuf");
    }
    if header(&request, "content-encoding")
        .is_some_and(|v| !v.trim().eq_ignore_ascii_case("identity"))
    {
        return respond(request, 415, "compressed OTLP is not accepted");
    }
    let mut body = Vec::new();
    if request
        .as_reader()
        .take(MAX_BODY_BYTES + 1)
        .read_to_end(&mut body)
        .is_err()
        || body.len() as u64 > MAX_BODY_BYTES
    {
        return respond(request, 400, "unreadable or oversized body");
    }
    match decode_inbound_logs(&body) {
        Err(refusal) => respond(request, 400, &refusal.to_string()),
        Ok(inbound) => {
            for filter in inbound.filters {
                options.filter_store.set(filter);
            }
            // A host callback must not take the receiver down.
            for verdict in inbound.verdicts {
                if let Some(callback) = &options.on_verdict {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        callback(verdict);
                    }));
                }
            }
            for decision in inbound.decisions {
                if let Some(callback) = &options.on_decision {
                    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        callback(decision);
                    }));
                }
            }
            let _ = request.respond(tiny_http::Response::empty(200));
        }
    }
}
