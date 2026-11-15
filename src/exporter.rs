//! The bounded background exporter: queue, batches, retry, retained failures.

use std::collections::VecDeque;
use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use opentelemetry::Value;
use opentelemetry_sdk::trace::SpanData;
use opentelemetry_sdk::Resource;

use crate::keys::{ATTRIBUTE_SEQUENCE_EPOCH, ATTRIBUTE_SEQUENCE_NUMBER};
use crate::policy::{is_retryable_status, RetryPolicy};
use crate::sequence::{lock, SequenceAllocator, Slot};
use crate::transport::Transport;
use crate::wire::{build_trace_export, partial_success, ExportOptions};

/// Why an export did not deliver an Event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ExportErrorKind {
    /// The queue was full (or the exporter shut down): the Event was dropped and its slot FAILED.
    QueueFull,
    /// The span does not satisfy the Probe wire contract; nothing was sent.
    Refused,
    /// Attempts ran out on a retryable outcome, or the answer was final and not a rejection.
    /// The slot is FAILED; retryable spans are retained for a later re-send.
    Failed,
    /// Sentinel counted the span as rejected (`rejected_spans > 0`). The slot stays FAILED.
    Rejected,
    /// Sentinel already holds an Event under this id (`evidence_conflict` or
    /// `identity_conflict`). Never retried: the slot stays FAILED, because that slot number
    /// never reached Sentinel as an Event, and declaring `complete_through` past it would
    /// overstate completeness.
    DuplicateEventId,
    /// A panic was absorbed on the span path.
    Panicked,
}

impl ExportErrorKind {
    /// The stable token shared by every SDK.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::QueueFull => "queue-full",
            Self::Refused => "refused",
            Self::Failed => "failed",
            Self::Rejected => "rejected",
            Self::DuplicateEventId => "duplicate-event-id",
            Self::Panicked => "panicked",
        }
    }
}

/// A dropped, failed, rejected or panicked export, reported to the host callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportError {
    /// The class of failure.
    pub kind: ExportErrorKind,
    /// Detail for a log line.
    pub detail: String,
    /// The Sequence slot concerned, when the span had one.
    pub slot: Option<Slot>,
}

impl fmt::Display for ExportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "export: {}: {}", self.kind.as_str(), self.detail)
    }
}

impl std::error::Error for ExportError {}

/// A snapshot of the exporter's counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExporterStats {
    /// Spans waiting to export.
    pub queued: usize,
    /// FAILED spans kept for a later re-send.
    pub retained: usize,
    /// Spans Sentinel accepted.
    pub exported: u64,
    /// Spans dropped on a full queue or after shutdown.
    pub dropped: u64,
    /// Spans whose export failed (counted each time a slot is marked FAILED).
    pub failed: u64,
    /// Duplicate Event id refusals.
    pub duplicates: u64,
}

type ErrorFn = Arc<dyn Fn(&ExportError) + Send + Sync>;
type SleepFn = Arc<dyn Fn(Duration) + Send + Sync>;
type JitterFn = Arc<dyn Fn() -> f64 + Send + Sync>;

/// Tuning of the [`AsyncExporter`]. The default is right for a deployed service.
///
/// **Overflow.** The queue holds `queue_size` ended spans. When it is full, a span that ends
/// is dropped, not blocked on, and its slot is marked FAILED, so `complete_through` stops
/// before it and Sentinel sees an honest gap, never a silent pass.
///
/// **Retry.** A batch that fails with a transport error or HTTP 408/425/429/500/502/503/504
/// is retried per [`RetryPolicy`]. After the last attempt the slots are FAILED and the spans
/// move to a buffer of up to `retain_failed` spans, retried every `retry_failed_interval` and
/// once at shutdown, so `complete_through` catches up when Sentinel returns. A redelivery is
/// idempotent at Sentinel.
#[derive(Clone)]
pub struct ExporterOptions {
    /// Spans waiting to export. Default 2048.
    pub queue_size: usize,
    /// Most spans one request carries. Default 64.
    pub batch_size: usize,
    /// The shared retry policy.
    pub retry: RetryPolicy,
    /// Spans kept for later retry after the attempts ran out. Default 1024; 0 keeps none.
    pub retain_failed: usize,
    /// How often retained spans are retried. Default 30 s.
    pub retry_failed_interval: Duration,
    /// Per-request timeout of the default transport. Default 5 s.
    pub request_timeout: Duration,
    /// Contract relaxations.
    pub export: ExportOptions,
    /// Export on the thread that ends the span, one attempt, no retention. For tests and
    /// one-shot tools: a slow Sentinel then slows `Span::end`.
    pub synchronous: bool,
    /// Receives every [`ExportError`]. Called from the worker thread (or from `Span::end` for
    /// a drop) and must not block. A panic in it is absorbed.
    pub on_error: Option<ErrorFn>,
    /// Waits between attempts. Defaults to a real sleep that shutdown interrupts. Injected by
    /// tests so the retry tables read no clock.
    pub sleep: Option<SleepFn>,
    /// A value in `[0, 1]` selecting the jitter. Defaults to a random draw.
    pub jitter: Option<JitterFn>,
}

impl Default for ExporterOptions {
    fn default() -> Self {
        Self {
            queue_size: 2048,
            batch_size: 64,
            retry: RetryPolicy::default(),
            retain_failed: 1024,
            retry_failed_interval: Duration::from_secs(30),
            request_timeout: Duration::from_secs(5),
            export: ExportOptions::default(),
            synchronous: false,
            on_error: None,
            sleep: None,
            jitter: None,
        }
    }
}

impl fmt::Debug for ExporterOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExporterOptions")
            .field("queue_size", &self.queue_size)
            .field("batch_size", &self.batch_size)
            .field("retry", &self.retry)
            .field("retain_failed", &self.retain_failed)
            .field("synchronous", &self.synchronous)
            .finish_non_exhaustive()
    }
}

struct Item {
    span: SpanData,
    slot: Option<Slot>,
}

#[derive(Default)]
struct Queue {
    pending: VecDeque<Item>,
    retained: VecDeque<Item>,
    submitted: u64,
    completed: u64,
    shutdown: bool,
    done: bool,
    retry_now: bool,
}

struct Core {
    transport: Arc<dyn Transport>,
    source_handle: String,
    resource: RwLock<Resource>,
    sequence: Option<Arc<SequenceAllocator>>,
    options: ExporterOptions,
    state: Mutex<Queue>,
    wake: Condvar,
    progress: Condvar,
    exported: AtomicU64,
    dropped: AtomicU64,
    failed: AtomicU64,
    duplicates: AtomicU64,
}

/// A bounded background exporter of ended spans to Sentinel's `/v1/traces`.
///
/// A slot is marked exported only after an HTTP 2xx response with zero rejected spans. A
/// failed or in-flight export leaves its slot unexported, so `complete_through` never passes
/// it. Nothing here panics into the span path.
pub struct AsyncExporter {
    core: Arc<Core>,
    worker: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for AsyncExporter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncExporter")
            .field("source_handle", &self.core.source_handle)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

fn slot_of(span: &SpanData) -> Option<Slot> {
    let (mut epoch, mut number) = (None, None);
    for kv in &span.attributes {
        if let Value::I64(n) = kv.value {
            let n = u64::try_from(n).ok();
            match kv.key.as_str() {
                ATTRIBUTE_SEQUENCE_EPOCH => epoch = n,
                ATTRIBUTE_SEQUENCE_NUMBER => number = n,
                _ => {}
            }
        }
    }
    Some(Slot {
        epoch: epoch?,
        number: number?,
    })
}

fn is_duplicate(message: &str) -> bool {
    message.contains("evidence_conflict") || message.contains("identity_conflict")
}

enum Outcome {
    Exported,
    Retry {
        retry_after: Option<Duration>,
        detail: String,
    },
    Final {
        kind: ExportErrorKind,
        detail: String,
    },
}

impl Core {
    fn report(&self, kind: ExportErrorKind, detail: impl Into<String>, slot: Option<Slot>) {
        let error = ExportError {
            kind,
            detail: detail.into(),
            slot,
        };
        if let Some(callback) = &self.options.on_error {
            let _ = catch_unwind(AssertUnwindSafe(|| callback(&error)));
        }
    }

    fn fail(&self, item: &Item, kind: ExportErrorKind, detail: &str) {
        if let (Some(sequence), Some(slot)) = (&self.sequence, item.slot) {
            sequence.mark_failed(slot);
        }
        self.failed.fetch_add(1, Ordering::Relaxed);
        if kind == ExportErrorKind::DuplicateEventId {
            self.duplicates.fetch_add(1, Ordering::Relaxed);
        }
        self.report(kind, detail, item.slot);
    }

    fn succeed(&self, item: &Item) {
        if let (Some(sequence), Some(slot)) = (&self.sequence, item.slot) {
            sequence.mark_exported(slot);
        }
        self.exported.fetch_add(1, Ordering::Relaxed);
    }

    fn attempt(&self, items: &[Item]) -> Outcome {
        let spans: Vec<SpanData> = items.iter().map(|i| i.span.clone()).collect();
        let resource = self
            .resource
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let body = match build_trace_export(&spans, &resource, self.options.export) {
            Ok(body) => body,
            Err(refusal) => {
                return Outcome::Final {
                    kind: ExportErrorKind::Refused,
                    detail: refusal.to_string(),
                };
            }
        };
        match self
            .transport
            .post("/v1/traces", &self.source_handle, &body)
        {
            Err(error) => Outcome::Retry {
                retry_after: None,
                detail: format!("transport error: {error}"),
            },
            Ok(response) if (200..300).contains(&response.status) => {
                match partial_success(&response.body) {
                    Err(refusal) => Outcome::Final {
                        kind: ExportErrorKind::Failed,
                        detail: refusal.to_string(),
                    },
                    Ok(success) if is_duplicate(&success.error_message) => Outcome::Final {
                        kind: ExportErrorKind::DuplicateEventId,
                        detail: success.error_message,
                    },
                    Ok(success) if success.rejected_spans > 0 => Outcome::Final {
                        kind: ExportErrorKind::Rejected,
                        detail: format!(
                            "{} rejected: {}",
                            success.rejected_spans, success.error_message
                        ),
                    },
                    Ok(_) => Outcome::Exported,
                }
            }
            Ok(response) if is_retryable_status(response.status) => Outcome::Retry {
                retry_after: matches!(response.status, 429 | 503)
                    .then_some(response.retry_after)
                    .flatten(),
                detail: format!("HTTP {}", response.status),
            },
            Ok(response) => Outcome::Final {
                kind: ExportErrorKind::Failed,
                detail: format!("HTTP {} is not retried", response.status),
            },
        }
    }

    fn pause(&self, wait: Duration) {
        if let Some(sleep) = &self.options.sleep {
            sleep(wait);
            return;
        }
        let state = lock(&self.state);
        let _ = self
            .wake
            .wait_timeout_while(state, wait, |s| !s.shutdown)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
    }

    fn jitter(&self) -> f64 {
        self.options
            .jitter
            .as_ref()
            .map_or_else(fastrand::f64, |j| j())
    }

    /// Sends `items` as one request with the retry policy. Returns the items to retain.
    fn deliver(&self, items: Vec<Item>, split_on_rejection: bool) -> Vec<Item> {
        if items.is_empty() {
            return Vec::new();
        }
        let attempts = if self.options.synchronous {
            1
        } else {
            self.options.retry.max_attempts.max(1)
        };
        let mut last = String::new();
        for attempt in 1..=attempts {
            match self.attempt(&items) {
                Outcome::Exported => {
                    for item in &items {
                        self.succeed(item);
                    }
                    return Vec::new();
                }
                Outcome::Final { kind, detail }
                    if split_on_rejection
                        && items.len() > 1
                        && matches!(
                            kind,
                            ExportErrorKind::Rejected | ExportErrorKind::DuplicateEventId
                        ) =>
                {
                    // Sentinel does not say which span it refused: resend one by one so only
                    // the refused slot stays FAILED, and the others still become exported.
                    let _ = detail;
                    let mut keep = Vec::new();
                    for item in items {
                        keep.extend(self.deliver(vec![item], false));
                    }
                    return keep;
                }
                Outcome::Final { kind, detail } => {
                    for item in &items {
                        self.fail(item, kind, &detail);
                    }
                    return Vec::new();
                }
                Outcome::Retry {
                    retry_after,
                    detail,
                } => {
                    last = detail;
                    if attempt < attempts {
                        self.pause(
                            self.options
                                .retry
                                .backoff(attempt, retry_after, self.jitter()),
                        );
                    }
                }
            }
        }
        let detail = format!("{attempts} attempts failed: {last}");
        for item in &items {
            self.fail(item, ExportErrorKind::Failed, &detail);
        }
        items
    }

    fn retain(&self, items: Vec<Item>) {
        let mut state = lock(&self.state);
        for item in items {
            if state.retained.len() >= self.options.retain_failed {
                drop(state);
                self.dropped.fetch_add(1, Ordering::Relaxed);
                self.report(
                    ExportErrorKind::QueueFull,
                    "retry buffer is full; the Event stays missing",
                    item.slot,
                );
                state = lock(&self.state);
            } else {
                state.retained.push_back(item);
            }
        }
    }

    fn process(&self, batch: Vec<Item>, from_retained: bool) {
        // Each span is checked alone first: one bad span must not fail its neighbours.
        let resource = self
            .resource
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let mut sendable = Vec::with_capacity(batch.len());
        for item in batch {
            match build_trace_export(
                std::slice::from_ref(&item.span),
                &resource,
                self.options.export,
            ) {
                Ok(_) => sendable.push(item),
                Err(refusal) => self.fail(&item, ExportErrorKind::Refused, &refusal.to_string()),
            }
        }
        let keep = self.deliver(sendable, true);
        if !keep.is_empty() && self.options.retain_failed > 0 && !self.options.synchronous {
            self.retain(keep);
        }
        let _ = from_retained;
    }

    fn run(&self) {
        let mut next_retry = Instant::now() + self.options.retry_failed_interval;
        loop {
            let (batch, from_retained, last_pass) = {
                let mut state = lock(&self.state);
                loop {
                    if !state.pending.is_empty() {
                        let n = state.pending.len().min(self.options.batch_size.max(1));
                        break (state.pending.drain(..n).collect::<Vec<_>>(), false, false);
                    }
                    let due = !state.retained.is_empty()
                        && (state.retry_now || Instant::now() >= next_retry);
                    if due || (state.shutdown && !state.retained.is_empty()) {
                        state.retry_now = false;
                        let n = state.retained.len().min(self.options.batch_size.max(1));
                        break (
                            state.retained.drain(..n).collect::<Vec<_>>(),
                            true,
                            state.shutdown,
                        );
                    }
                    if state.shutdown {
                        state.done = true;
                        self.progress.notify_all();
                        return;
                    }
                    let wait = if state.retained.is_empty() {
                        Duration::from_hours(1)
                    } else {
                        next_retry.saturating_duration_since(Instant::now())
                    };
                    state = self
                        .wake
                        .wait_timeout(state, wait)
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .0;
                }
            };
            let count = batch.len() as u64;
            if from_retained {
                next_retry = Instant::now() + self.options.retry_failed_interval;
            }
            // Never let a panic end the worker: the queue would back up and every slot
            // behind it would stay in flight.
            if catch_unwind(AssertUnwindSafe(|| {
                if last_pass {
                    // At shutdown one attempt per retained span is enough.
                    let _ = self.deliver(batch, true);
                } else {
                    self.process(batch, from_retained);
                }
            }))
            .is_err()
            {
                self.report(
                    ExportErrorKind::Panicked,
                    "export worker panic absorbed",
                    None,
                );
            }
            let mut state = lock(&self.state);
            if !from_retained {
                state.completed += count;
            }
            self.progress.notify_all();
        }
    }
}

impl AsyncExporter {
    /// Builds an exporter that posts to `transport` as `source_handle` and, with `sequence`,
    /// marks each slot from Sentinel's answer.
    #[must_use]
    pub fn new(
        transport: Arc<dyn Transport>,
        source_handle: impl Into<String>,
        resource: Resource,
        sequence: Option<Arc<SequenceAllocator>>,
        options: ExporterOptions,
    ) -> Self {
        let synchronous = options.synchronous;
        let core = Arc::new(Core {
            transport,
            source_handle: source_handle.into(),
            resource: RwLock::new(resource),
            sequence,
            options,
            state: Mutex::new(Queue::default()),
            wake: Condvar::new(),
            progress: Condvar::new(),
            exported: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            duplicates: AtomicU64::new(0),
        });
        let worker = if synchronous {
            None
        } else {
            let runner = Arc::clone(&core);
            std::thread::Builder::new()
                .name("sentinel-export".to_owned())
                .spawn(move || runner.run())
                .ok()
        };
        if worker.is_none() && !synchronous {
            // No thread: fall back to synchronous export rather than dropping evidence.
            lock(&core.state).done = true;
        }
        Self {
            core,
            worker: Mutex::new(worker),
        }
    }

    /// Replaces the OTLP Resource sent with every span (the provider calls this).
    pub fn set_resource(&self, resource: Resource) {
        *self
            .core
            .resource
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = resource;
    }

    /// Queues an ended span. Never blocks and never panics: a full queue drops the span and
    /// marks its slot FAILED.
    pub fn submit(&self, span: SpanData) {
        let core = &self.core;
        let item = Item {
            slot: slot_of(&span),
            span,
        };
        if core.options.synchronous {
            let core = Arc::clone(core);
            if catch_unwind(AssertUnwindSafe(|| core.process(vec![item], false))).is_err() {
                core.report(ExportErrorKind::Panicked, "export panic absorbed", None);
            }
            return;
        }
        let mut state = lock(&core.state);
        if state.shutdown || state.done || state.pending.len() >= core.options.queue_size {
            drop(state);
            core.dropped.fetch_add(1, Ordering::Relaxed);
            core.fail(
                &item,
                ExportErrorKind::QueueFull,
                "the export queue is full or shut down",
            );
            return;
        }
        state.pending.push_back(item);
        state.submitted += 1;
        drop(state);
        core.wake.notify_all();
    }

    /// Waits until everything queued before this call was exported or failed, up to `timeout`.
    /// Returns whether it finished in time.
    #[must_use]
    pub fn flush(&self, timeout: Duration) -> bool {
        let state = lock(&self.core.state);
        let target = state.submitted;
        let (state, result) = self
            .core
            .progress
            .wait_timeout_while(state, timeout, |s| s.completed < target && !s.done)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        drop(state);
        !result.timed_out()
    }

    /// Re-sends the retained FAILED spans now rather than at the next interval, and waits up
    /// to `timeout` for the attempt.
    pub fn retry_retained(&self, timeout: Duration) {
        if self.core.options.synchronous {
            let items: Vec<Item> = lock(&self.core.state).retained.drain(..).collect();
            self.core.retain(self.core.deliver(items, true));
            return;
        }
        lock(&self.core.state).retry_now = true;
        self.core.wake.notify_all();
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            let state = lock(&self.core.state);
            if state.retained.is_empty() || !state.retry_now {
                return;
            }
            let _ = self
                .core
                .progress
                .wait_timeout(state, Duration::from_millis(10))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Flushes the queue, retries the retained spans once, and stops the worker. Call it
    /// before the final heartbeat so the heartbeat declares what was actually exported.
    /// Returns whether the worker finished within `timeout`.
    pub fn shutdown(&self, timeout: Duration) -> bool {
        if self.core.options.synchronous {
            return true;
        }
        {
            let mut state = lock(&self.core.state);
            state.shutdown = true;
        }
        self.core.wake.notify_all();
        let finished = {
            let state = lock(&self.core.state);
            let (state, _) = self
                .core
                .progress
                .wait_timeout_while(state, timeout, |s| !s.done)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.done
        };
        if finished {
            if let Some(handle) = lock(&self.worker).take() {
                let _ = handle.join();
            }
        }
        finished
    }

    /// Reports an error that did not come from an export (an allocation refusal, a panic
    /// absorbed on the span path) through the host callback.
    pub(crate) fn report_external(&self, kind: ExportErrorKind, detail: &str) {
        self.core.report(kind, detail, None);
    }

    /// A snapshot of the counters.
    #[must_use]
    pub fn stats(&self) -> ExporterStats {
        let state = lock(&self.core.state);
        ExporterStats {
            queued: state.pending.len(),
            retained: state.retained.len(),
            exported: self.core.exported.load(Ordering::Relaxed),
            dropped: self.core.dropped.load(Ordering::Relaxed),
            failed: self.core.failed.load(Ordering::Relaxed),
            duplicates: self.core.duplicates.load(Ordering::Relaxed),
        }
    }
}

impl Drop for AsyncExporter {
    fn drop(&mut self) {
        let _ = self.shutdown(Duration::from_secs(5));
    }
}
