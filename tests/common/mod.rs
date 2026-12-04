//! Shared test support: fixture lookup, a local OTLP receiver and a scripted transport.
#![allow(dead_code)]

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use opentelemetry::trace::{Span as _, TraceContextExt as _, Tracer as _};
use opentelemetry::{Context, KeyValue};
use opentelemetry_sdk::trace::{SdkTracerProvider, Tracer};
use sentinel_probe_sdk::{
    AsyncExporter, ExportError, ExporterOptions, FilterStore, HostStamp, ProbeSpanProcessor,
    SequenceAllocator, SequenceOptions, Transport, TransportResponse,
};

/// The conformance fixture root: `testdata/` next to the crate in a mirror, two levels up in
/// the source repository.
pub fn testdata() -> PathBuf {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mirror = manifest.join("testdata");
    if mirror.is_dir() {
        mirror
    } else {
        manifest.join("..").join("..").join("testdata")
    }
}

pub fn conformance(name: &str) -> serde_json::Value {
    let path = testdata().join("probe-sdk-conformance").join(name);
    serde_json::from_slice(
        &std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display())),
    )
    .unwrap()
}

/// The executed-vector report (#489). With `SENTINEL_CONFORMANCE_REPORT_DIR` set, a conformance
/// test writes `<dir>/rust/<suite kind>/<part>.json` once every case it lists has passed;
/// `tools/check-probe-sdk-conformance.py --executed` counts the ids. Unset, nothing is written.
pub fn write_report(suite_kind: &str, part: &str, format_version: &str, executed: &[String]) {
    let Some(root) = std::env::var_os("SENTINEL_CONFORMANCE_REPORT_DIR").filter(|v| !v.is_empty())
    else {
        return;
    };
    assert!(
        !part.is_empty()
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')),
        "bad report part {part}"
    );
    let manifest = conformance("manifest-v1.json");
    let body = serde_json::json!({
        "manifest_version": manifest["format_version"],
        "format_version": format_version,
        "executed": executed,
    });
    let dir = PathBuf::from(root).join("rust").join(suite_kind);
    std::fs::create_dir_all(&dir).unwrap();
    let temporary = dir.join(format!(".{part}.{}.tmp", std::process::id()));
    std::fs::write(&temporary, body.to_string()).unwrap();
    std::fs::rename(&temporary, dir.join(format!("{part}.json"))).unwrap();
}

pub fn uint(value: &serde_json::Value) -> u64 {
    value
        .as_str()
        .expect("decimal string")
        .parse()
        .expect("u64")
}

pub fn suite(kind: &str) -> serde_json::Value {
    let manifest = conformance("manifest-v1.json");
    assert_eq!(manifest["format_version"], "1.6.0");
    let entry = manifest["suites"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["kind"] == kind)
        .unwrap_or_else(|| panic!("suite {kind} is not in the manifest"));
    let doc = conformance(entry["path"].as_str().unwrap());
    assert_eq!(doc["kind"], kind);
    doc
}

#[derive(Debug, Clone)]
pub struct Captured {
    pub path: String,
    pub source_handle: Option<String>,
    pub content_type: Option<String>,
    pub authorization: Option<String>,
    pub body: Vec<u8>,
}

/// A loopback OTLP/HTTP receiver that records every request and answers with `reply`.
pub struct Stub {
    pub base: String,
    pub requests: Arc<Mutex<Vec<Captured>>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

type Reply = dyn Fn(&Captured) -> (u16, Vec<u8>) + Send + Sync;

impl Stub {
    pub fn start(reply: Box<Reply>) -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let addr = server.server_addr().to_ip().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (log, flag) = (Arc::clone(&requests), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            while !flag.load(Ordering::Acquire) {
                let Ok(Some(mut request)) = server.recv_timeout(Duration::from_millis(25)) else {
                    continue;
                };
                let header = |request: &tiny_http::Request, name: &str| {
                    request
                        .headers()
                        .iter()
                        .find(|h| h.field.as_str().as_str().eq_ignore_ascii_case(name))
                        .map(|h| h.value.as_str().to_owned())
                };
                let (source_handle, content_type, authorization) = (
                    header(&request, "x-sentinel-source-handle"),
                    header(&request, "content-type"),
                    header(&request, "authorization"),
                );
                let mut body = Vec::new();
                std::io::Read::read_to_end(request.as_reader(), &mut body).unwrap();
                let captured = Captured {
                    path: request.url().to_owned(),
                    source_handle,
                    content_type,
                    authorization,
                    body,
                };
                let (status, answer) = reply(&captured);
                log.lock().unwrap().push(captured);
                let _ = request
                    .respond(tiny_http::Response::from_data(answer).with_status_code(status));
            }
        });
        Self {
            base: format!("http://{addr}"),
            requests,
            stop,
            thread: Some(thread),
        }
    }

    pub fn accepting() -> Self {
        Self::start(Box::new(|_| (200, Vec::new())))
    }

    pub fn captured(&self, path: &str) -> Vec<Captured> {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.path == path)
            .cloned()
            .collect()
    }
}

impl Drop for Stub {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// What a scripted POST answers.
#[derive(Clone)]
pub enum Reply1 {
    Status(u16),
    StatusRetryAfter(u16, Duration),
    Body(u16, Vec<u8>),
    TransportError,
}

/// Replays `replies` in order, then repeats the last one. Records every body.
pub struct Script {
    replies: Mutex<VecDeque<Reply1>>,
    last: Mutex<Reply1>,
    pub bodies: Mutex<Vec<Vec<u8>>>,
}

impl Script {
    pub fn new(replies: Vec<Reply1>) -> Arc<Self> {
        let last = replies.last().cloned().unwrap_or(Reply1::Status(200));
        Arc::new(Self {
            replies: Mutex::new(replies.into()),
            last: Mutex::new(last),
            bodies: Mutex::new(Vec::new()),
        })
    }

    pub fn calls(&self) -> usize {
        self.bodies.lock().unwrap().len()
    }
}

impl Transport for Script {
    fn post(&self, _path: &str, _handle: &str, body: &[u8]) -> Result<TransportResponse, String> {
        self.bodies.lock().unwrap().push(body.to_vec());
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| self.last.lock().unwrap().clone());
        match reply {
            Reply1::TransportError => Err("connection refused".to_owned()),
            Reply1::Status(status) => Ok(TransportResponse {
                status,
                retry_after: None,
                body: Vec::new(),
            }),
            Reply1::StatusRetryAfter(status, wait) => Ok(TransportResponse {
                status,
                retry_after: Some(wait),
                body: Vec::new(),
            }),
            Reply1::Body(status, body) => Ok(TransportResponse {
                status,
                retry_after: None,
                body,
            }),
        }
    }
}

/// An OTLP `ExportTraceServiceResponse` body carrying `partial_success`.
pub fn partial_success_body(rejected: u8, message: &str) -> Vec<u8> {
    let message = message.as_bytes();
    let inner_len = 2 + 2 + message.len();
    let mut out = vec![
        0x0a,
        u8::try_from(inner_len).unwrap(),
        0x08,
        rejected,
        0x12,
        u8::try_from(message.len()).unwrap(),
    ];
    out.extend_from_slice(message);
    out
}

/// A tracer provider with a Probe on it, over an injected transport and a fixed clock.
pub struct Rig {
    pub provider: SdkTracerProvider,
    pub tracer: Tracer,
    pub exporter: Arc<AsyncExporter>,
    pub sequence: Arc<SequenceAllocator>,
    pub errors: Arc<Mutex<Vec<ExportError>>>,
    pub sleeps: Arc<Mutex<Vec<Duration>>>,
    pub filters: Arc<FilterStore>,
}

pub fn rig(transport: Arc<dyn Transport>, mut options: ExporterOptions) -> Rig {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let sleeps = Arc::new(Mutex::new(Vec::new()));
    let (e, s) = (Arc::clone(&errors), Arc::clone(&sleeps));
    options.on_error = Some(Arc::new(move |error| e.lock().unwrap().push(error.clone())));
    options.sleep = Some(Arc::new(move |wait| s.lock().unwrap().push(wait)));
    options.jitter = Some(Arc::new(|| 1.0));
    let sequence = Arc::new(
        SequenceAllocator::new(SequenceOptions {
            now: Some(Arc::new(|| 1_794_000_000_000 * 1_000_000)),
            ..SequenceOptions::default()
        })
        .unwrap(),
    );
    let filters = Arc::new(FilterStore::default());
    let processor = ProbeSpanProcessor::builder("http://127.0.0.1:1", "probe-test")
        .transport(transport)
        .sequence(Arc::clone(&sequence))
        .filter_store(Arc::clone(&filters))
        .host_stamp(HostStamp {
            source_handle: "probe-test".to_owned(),
            schema_version: "1".to_owned(),
            claimed_sensitivity: String::new(),
        })
        .options(options)
        .build()
        .unwrap();
    let exporter = Arc::clone(processor.exporter());
    let provider = SdkTracerProvider::builder()
        .with_span_processor(processor)
        .build();
    let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, "probe-test");
    Rig {
        provider,
        tracer,
        exporter,
        sequence,
        errors,
        sleeps,
        filters,
    }
}

impl Rig {
    /// Starts and ends one root span named `name`.
    pub fn emit(&self, name: &'static str) {
        let mut span = self.tracer.start(name);
        span.end();
    }

    /// A parent span, a child under it, both ended; returns nothing: read the wire.
    pub fn emit_chain(&self) {
        let parent = self.tracer.start("order.placed");
        let cx = Context::current_with_span(parent);
        let mut child = self.tracer.start_with_context("payment.charged", &cx);
        child.set_attribute(KeyValue::new("amount", 12));
        child.end();
        cx.span().end();
    }
}
