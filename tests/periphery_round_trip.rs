//! Same-machine round trip against the real `sentinel-periphery` on 127.0.0.1: a `SagaShop`
//! charge and a linked ship export through the Rust Probe, and the Verdict comes back to the
//! SDK's log receiver. `just harness-probe-sdk-rust` and `just test` build the binary and set
//! `SENTINEL_PERIPHERY_BIN`. When it is unset each test prints a line and returns, because libtest
//! has no runtime skip; `just test` also sets `SENTINEL_REQUIRE_PERIPHERY_BIN=1`, which turns that
//! silent return into a panic so a skipped round trip fails the gate (#478).

mod common;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use opentelemetry::trace::{Span as _, SpanKind, Tracer as _};
use opentelemetry::KeyValue;
use opentelemetry_sdk::trace::SdkTracerProvider;
use sentinel_probe_sdk::model::{
    OccurrenceTime, ProducerCompletenessSignal, SourceActivityState, VerdictOutcome,
};
use sentinel_probe_sdk::{
    encode_completeness, from_i64, ExporterOptions, FilterStore, HttpTransport, LogReceiver,
    ProbeSpanProcessor, ReceiverOptions, Transport,
};

struct Stack {
    base: String,
    child: Child,
    verdicts: Arc<Mutex<Vec<(String, i32)>>>,
    _receiver: LogReceiver,
}

impl Drop for Stack {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(10)))
        .build()
        .into()
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start() -> Option<Stack> {
    let Some(bin) = std::env::var("SENTINEL_PERIPHERY_BIN")
        .ok()
        .filter(|b| !b.is_empty())
    else {
        assert!(
            std::env::var("SENTINEL_REQUIRE_PERIPHERY_BIN").as_deref() != Ok("1"),
            "SENTINEL_PERIPHERY_BIN is unset but SENTINEL_REQUIRE_PERIPHERY_BIN=1 requires the round trip"
        );
        eprintln!("SENTINEL_PERIPHERY_BIN is unset; harness-probe-sdk-rust builds sentinel-periphery and sets it");
        return None;
    };
    let verdicts = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&verdicts);
    let mut options = ReceiverOptions::new(Arc::new(FilterStore::default()));
    options.on_verdict = Some(Arc::new(move |v| {
        sink.lock().unwrap().push((v.id, v.outcome));
    }));
    let receiver = LogReceiver::start(options).unwrap();
    let base = format!("http://127.0.0.1:{}", free_port());
    let mut child = Command::new(bin)
        .env("SENTINEL_STORE", "memory")
        .env("SENTINEL_LISTEN", base.trim_start_matches("http://"))
        .env("SENTINEL_PROBE_LOG_URL", receiver.url())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn sentinel-periphery");
    let stdout = child.stdout.take().unwrap();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if line.contains("listening on") {
                let _ = ready_tx.send(());
            }
        }
    });
    ready_rx
        .recv_timeout(Duration::from_secs(20))
        .expect("sentinel-periphery did not listen");
    let stack = Stack {
        base,
        child,
        verdicts,
        _receiver: receiver,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while agent()
        .get(&format!("{}/healthz", stack.base))
        .call()
        .ok()
        .map(|r| r.status().as_u16())
        != Some(200)
    {
        assert!(Instant::now() < deadline, "periphery healthz failed");
        std::thread::sleep(Duration::from_millis(20));
    }
    Some(stack)
}

fn cover(stack: &Stack) {
    let transport = HttpTransport::new(&stack.base, Duration::from_secs(5)).unwrap();
    for handle in ["sagashop-payment", "sagashop-order"] {
        let when = OccurrenceTime {
            clock_domain_id: "unix".to_owned(),
            nanoseconds: Some(from_i64(1_700_000_000_000_000_000)),
            uncertainty_nanoseconds: 0,
        };
        let signal = ProducerCompletenessSignal {
            sequence_epoch: 7,
            last_emitted: Some(1),
            complete_through: Some(1),
            producer_reported_at: Some(when.clone()),
            acknowledged_filter_epoch: Some(1),
            activity: SourceActivityState::Active as i32,
            activity_since: Some(when),
            ..Default::default()
        };
        let body = encode_completeness(&signal, handle).unwrap();
        let response = transport.post("/v1/logs", handle, &body).unwrap();
        assert!(
            (200..300).contains(&response.status),
            "completeness {handle}: {}",
            response.status
        );
    }
}

fn bootstrap(stack: &Stack) {
    let body = serde_json::json!({"observed_at": {"sentinel_clock_id": "sentinel", "nanoseconds": 1_700_000_000_000_000_000_i64}});
    let response = agent()
        .post(&format!("{}/v1/filters/bootstrap-cat1", stack.base))
        .header("content-type", "application/json")
        .send(body.to_string().as_bytes())
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
}

fn settled(stack: &Stack) {
    let url = format!("{}/v1/evaluations/queue", stack.base);
    let fetch = || {
        let mut response = agent().get(&url).call().unwrap();
        serde_json::from_slice::<serde_json::Value>(&response.body_mut().read_to_vec().unwrap())
            .unwrap()
    };
    let target = fetch()["requested"].as_i64().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let counters = fetch();
        if counters["completed"].as_i64().unwrap() >= target {
            assert_eq!(counters["failed_passes"].as_i64().unwrap(), 0);
            return;
        }
        assert!(Instant::now() < deadline, "evaluations did not settle");
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn tracer(stack: &Stack, handle: &str) -> (SdkTracerProvider, opentelemetry_sdk::trace::Tracer) {
    let processor = ProbeSpanProcessor::builder(stack.base.clone(), handle)
        .options(ExporterOptions {
            synchronous: true,
            ..ExporterOptions::default()
        })
        .build()
        .unwrap();
    let provider = SdkTracerProvider::builder()
        .with_resource(
            opentelemetry_sdk::Resource::builder_empty()
                .with_service_name(handle.to_owned())
                .build(),
        )
        .with_span_processor(processor)
        .build();
    let tracer = opentelemetry::trace::TracerProvider::tracer(&provider, handle.to_owned());
    (provider, tracer)
}

fn export_span(
    tracer: &opentelemetry_sdk::trace::Tracer,
    name: &'static str,
    event_id: &str,
    parent: Option<&str>,
    extra: Vec<KeyValue>,
) {
    let start = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let mut attributes = vec![
        KeyValue::new("sentinel.event.id", event_id.to_owned()),
        KeyValue::new("sentinel.sequence.epoch", 7_i64),
        KeyValue::new("sentinel.sequence.number", 1_i64),
        KeyValue::new("sentinel.schema.version", "sagashop-contract-v1"),
        KeyValue::new("sentinel.acknowledged_filter_epoch", 1_i64),
        KeyValue::new("sentinel.claimed_sensitivity", "SENSITIVITY_INTERNAL"),
    ];
    if let Some(parent) = parent {
        attributes.push(KeyValue::new("sentinel.parent.event.id", parent.to_owned()));
    }
    attributes.extend(extra);
    let mut span = tracer
        .span_builder(name)
        .with_kind(SpanKind::Internal)
        .with_start_time(start)
        .with_attributes(attributes)
        .start(tracer);
    span.end_with_timestamp(start + Duration::from_millis(5));
}

#[test]
fn a_charge_and_a_linked_ship_observe_a_verdict() {
    let Some(stack) = start() else {
        return;
    };
    cover(&stack);
    bootstrap(&stack);
    let (_payment_provider, payment) = tracer(&stack, "sagashop-payment");
    let (_order_provider, order) = tracer(&stack, "sagashop-order");
    export_span(
        &payment,
        "sagashop.payment.charge.completed",
        "01f0c0ffee-charge",
        None,
        vec![
            KeyValue::new("sagashop.payment.status", "success"),
            KeyValue::new("sagashop.order.id", "order-1001"),
        ],
    );
    settled(&stack);
    assert!(
        stack.verdicts.lock().unwrap().is_empty(),
        "a charge alone is not a pass"
    );
    export_span(
        &order,
        "sagashop.order.ship.requested",
        "01f0c0ffee-ship",
        Some("01f0c0ffee-charge"),
        vec![KeyValue::new("sagashop.order.id", "order-1001")],
    );
    settled(&stack);
    let verdicts = stack.verdicts.lock().unwrap().clone();
    assert!(
        verdicts
            .iter()
            .any(|(id, _)| id.contains("sagashop.p4.ship-requires-prior-charge")),
        "verdicts = {verdicts:?}"
    );
}

#[test]
fn a_ship_without_a_charge_is_not_satisfy() {
    let Some(stack) = start() else {
        return;
    };
    cover(&stack);
    bootstrap(&stack);
    let (_payment_provider, payment) = tracer(&stack, "sagashop-payment");
    let (_order_provider, order) = tracer(&stack, "sagashop-order");
    export_span(
        &payment,
        "sagashop.payment.charge.completed",
        "01f0c0ffee-declin",
        None,
        vec![
            KeyValue::new("sagashop.payment.status", "declined"),
            KeyValue::new("sagashop.order.id", "order-2002"),
        ],
    );
    export_span(
        &order,
        "sagashop.order.ship.requested",
        "01f0c0ffee-noship",
        None,
        vec![KeyValue::new("sagashop.order.id", "order-2002")],
    );
    settled(&stack);
    let verdicts = stack.verdicts.lock().unwrap().clone();
    assert!(
        !verdicts.is_empty(),
        "a covered ship with no successful charge produced no Verdict"
    );
    for (id, outcome) in verdicts {
        assert_ne!(
            outcome,
            VerdictOutcome::Satisfy as i32,
            "a ship with no charge must not be Satisfy: {id}"
        );
    }
}
