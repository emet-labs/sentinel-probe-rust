//! The completeness heartbeat: periodic `ProducerCompletenessSignal`s for one source (#461).

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use crate::error::Refusal;
use crate::int128::from_i64;
use crate::model::{ProducerCompletenessSignal, SourceActivityState};
use crate::sequence::{
    lock, system_clock, Clock, DeclarationSource, EpochDeclaration, SequenceDeclaration,
};
use crate::transport::{Transport, TransportResponse};
use crate::wire::encode_completeness;

/// The producer clock domain every heartbeat signal names.
const UNIX_CLOCK_DOMAIN: &str = "unix";

/// The interval used when [`HeartbeatConfig::interval`] is `None`. Sentinel's active-silence
/// bound is 60 s.
pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

/// Stable heartbeat error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HeartbeatErrorCode {
    /// The acknowledged Filter epoch went below one already sent for the current Sequence
    /// Epoch, so nothing was sent.
    FilterEpochRegressed,
    /// Sentinel refused a signal or the send failed.
    NotAccepted,
}

impl HeartbeatErrorCode {
    /// The stable token shared by every SDK.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FilterEpochRegressed => "filter-epoch-regressed",
            Self::NotAccepted => "not-accepted",
        }
    }
}

/// A refused signal or a regressed Filter epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeartbeatError {
    /// What happened.
    pub code: HeartbeatErrorCode,
    /// Detail, such as the send error.
    pub detail: String,
}

impl fmt::Display for HeartbeatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "heartbeat: {}: {}", self.code.as_str(), self.detail)
    }
}

impl std::error::Error for HeartbeatError {}

/// One signal a report sent and whether Sentinel accepted it.
#[derive(Debug, Clone, PartialEq)]
pub struct CompletenessReport {
    /// Sequence Epoch the signal declares.
    pub sequence_epoch: u64,
    /// `last_emitted`.
    pub last_emitted: u64,
    /// `complete_through`.
    pub complete_through: u64,
    /// The acknowledged Filter epoch sent.
    pub acknowledged_filter_epoch: u64,
    /// Whether Sentinel accepted it.
    pub accepted: bool,
    /// The send error when the signal was not accepted.
    pub error: Option<String>,
    /// The signal as sent.
    pub signal: ProducerCompletenessSignal,
}

type SendFn = Arc<dyn Fn(&ProducerCompletenessSignal) -> Result<(), String> + Send + Sync>;
type EpochFn = Arc<dyn Fn() -> Option<u64> + Send + Sync>;
type ErrorFn = Arc<dyn Fn(&HeartbeatError) + Send + Sync>;

/// Configuration of a [`CompletenessHeartbeat`]. Clock, schedule and send function are
/// injectable so no unit test reads a wall clock.
#[derive(Clone, Default)]
pub struct HeartbeatConfig {
    /// The source's allocator (or any [`DeclarationSource`]). Required.
    pub source: Option<Arc<dyn DeclarationSource>>,
    /// Returns the acknowledged Filter epoch, or `None` when no Filter is held (sent as 0).
    pub filter_epoch: Option<EpochFn>,
    /// Delivers one signal; `Ok` means Sentinel accepted it. When `None`, the signal is posted
    /// through `transport` to `/v1/logs` as `source_handle`.
    pub send: Option<SendFn>,
    /// Transport for the default send. Required when `send` is `None`.
    pub transport: Option<Arc<dyn Transport>>,
    /// The deployment handle for the default send.
    pub source_handle: String,
    /// Wall clock; defaults to the system clock.
    pub now: Option<Clock>,
    /// Interval between reports, 1 s to 59.999 s. `None` means
    /// [`DEFAULT_HEARTBEAT_INTERVAL`].
    pub interval: Option<Duration>,
    /// Schedule nothing: reports happen only on [`CompletenessHeartbeat::report`].
    pub manual: bool,
    /// Receives each [`HeartbeatError`]. Defaults to discarding them.
    pub on_error: Option<ErrorFn>,
}

impl fmt::Debug for HeartbeatConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeartbeatConfig")
            .field("source_handle", &self.source_handle)
            .field("interval", &self.interval)
            .field("manual", &self.manual)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Accepted {
    epoch: u64,
    last_emitted: u64,
    complete_through: u64,
    ack: u64,
}

struct State {
    idle: bool,
    activity_since: i64,
    idle_mark: EpochDeclaration,
    last_reported_at: i64,
    last_accepted: Option<Accepted>,
    ack_floor: HashMap<u64, u64>,
    stopped: bool,
}

struct Shared {
    source: Arc<dyn DeclarationSource>,
    filter_epoch: Option<EpochFn>,
    send: SendFn,
    now: Clock,
    on_error: ErrorFn,
    state: Mutex<State>,
    /// Serializes reports: one runs at a time, and a caller waits for the one ahead of it.
    report_lock: Mutex<()>,
    quit: Mutex<bool>,
    quit_signal: Condvar,
}

/// Sends periodic producer completeness for one source (#461).
///
/// Each report declares the allocator's epoch, `last_emitted` and `complete_through`. Between
/// reports with no change every field but `producer_reported_at` is identical, so Sentinel
/// treats the heartbeat as a restatement and writes no Verdict revision.
/// `producer_reported_at` never goes backwards and never precedes `activity_since`, even when
/// the clock steps back.
///
/// Before the first accepted signal of a new epoch, the previous epoch's final declaration is
/// restated once per report unless Sentinel already accepted it under the current acknowledged
/// Filter epoch. A heartbeat never regresses an acknowledged Filter epoch within one Sequence
/// Epoch: it sends nothing and reports [`HeartbeatErrorCode::FilterEpochRegressed`].
pub struct CompletenessHeartbeat {
    shared: Arc<Shared>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl fmt::Debug for CompletenessHeartbeat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompletenessHeartbeat")
            .finish_non_exhaustive()
    }
}

impl CompletenessHeartbeat {
    /// Validates `config`, builds the heartbeat (ACTIVE since this instant) and, unless
    /// `manual`, starts its schedule on a background thread.
    pub fn start(config: HeartbeatConfig) -> Result<Self, Refusal> {
        let source = config
            .source
            .ok_or_else(|| Refusal::new("missing-declaration-source", ""))?;
        let send: SendFn = if let Some(send) = config.send {
            send
        } else {
            if config.source_handle.trim().is_empty() {
                return Err(Refusal::new("missing-source-handle", ""));
            }
            let transport = config
                .transport
                .ok_or_else(|| Refusal::new("missing-transport", ""))?;
            let handle = config.source_handle.clone();
            Arc::new(move |signal: &ProducerCompletenessSignal| {
                let body = encode_completeness(signal, &handle).map_err(|e| e.to_string())?;
                let TransportResponse { status, .. } =
                    transport.post("/v1/logs", &handle, &body)?;
                if (200..300).contains(&status) {
                    Ok(())
                } else {
                    Err(format!("HTTP {status}"))
                }
            })
        };
        let interval = config.interval.unwrap_or(DEFAULT_HEARTBEAT_INTERVAL);
        if interval < Duration::from_secs(1) || interval >= Duration::from_mins(1) {
            return Err(Refusal::new(
                "invalid-heartbeat-interval",
                format!("{interval:?}"),
            ));
        }
        let now = config.now.unwrap_or_else(system_clock);
        let started = now();
        let shared = Arc::new(Shared {
            source,
            filter_epoch: config.filter_epoch,
            send,
            now,
            on_error: config.on_error.unwrap_or_else(|| Arc::new(|_| {})),
            state: Mutex::new(State {
                idle: false,
                activity_since: started,
                idle_mark: EpochDeclaration::default(),
                last_reported_at: 0,
                last_accepted: None,
                ack_floor: HashMap::new(),
                stopped: false,
            }),
            report_lock: Mutex::new(()),
            quit: Mutex::new(false),
            quit_signal: Condvar::new(),
        });
        let thread = if config.manual {
            None
        } else {
            let worker = Arc::clone(&shared);
            Some(
                std::thread::Builder::new()
                    .name("sentinel-heartbeat".to_owned())
                    .spawn(move || run(&worker, interval))
                    .map_err(|e| Refusal::new("heartbeat-thread", e.to_string()))?,
            )
        };
        Ok(Self {
            shared,
            thread: Mutex::new(thread),
        })
    }

    /// Declares and sends. Reports run one at a time; a call made during a report waits for it
    /// and then runs its own, built when it starts.
    #[must_use]
    pub fn report(&self) -> Vec<CompletenessReport> {
        report_once(&self.shared)
    }

    /// Marks the source intentionally idle. The next allocation ends it.
    pub fn declare_idle(&self) {
        let mut state = lock(&self.shared.state);
        if state.idle {
            return;
        }
        state.idle = true;
        state.activity_since = (self.shared.now)().max(state.last_reported_at);
        state.idle_mark = mark_of(&self.shared.source.declaration());
    }

    /// Ends an intentional idle.
    pub fn declare_active(&self) {
        let mut state = lock(&self.shared.state);
        if !state.idle {
            return;
        }
        state.idle = false;
        state.activity_since = (self.shared.now)().max(state.last_reported_at);
    }

    /// Makes the source go silent: ends the schedule and sends nothing more.
    pub fn stop(&self) {
        self.quit_schedule();
        lock(&self.shared.state).stopped = true;
        self.join();
    }

    /// Ends the schedule, waits for a running report, sends one final report and then stops.
    /// The final signal is a close only if nothing is unresolved: let exports settle first.
    pub fn shutdown(&self) -> Vec<CompletenessReport> {
        self.quit_schedule();
        self.join();
        let reports = report_once(&self.shared);
        lock(&self.shared.state).stopped = true;
        reports
    }

    fn quit_schedule(&self) {
        *lock(&self.shared.quit) = true;
        self.shared.quit_signal.notify_all();
    }

    fn join(&self) {
        if let Some(handle) = lock(&self.thread).take() {
            let _ = handle.join();
        }
    }
}

impl Drop for CompletenessHeartbeat {
    fn drop(&mut self) {
        self.quit_schedule();
        self.join();
    }
}

fn run(shared: &Shared, interval: Duration) {
    loop {
        {
            let quit = lock(&shared.quit);
            let (quit, _) = shared
                .quit_signal
                .wait_timeout_while(quit, interval, |quit| !*quit)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if *quit {
                return;
            }
        }
        // A panic in a host-supplied callback must not end the schedule.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| report_once(shared)));
    }
}

fn mark_of(declared: &SequenceDeclaration) -> EpochDeclaration {
    EpochDeclaration {
        epoch: declared.current.epoch,
        last_emitted: declared.current.last_emitted,
        complete_through: 0,
        ..EpochDeclaration::default()
    }
}

fn report_once(shared: &Shared) -> Vec<CompletenessReport> {
    let _serial = lock(&shared.report_lock);
    let (declared, ack, plan, regressed, signals);
    {
        let mut state = lock(&shared.state);
        if state.stopped {
            return Vec::new();
        }
        // The instant is fixed before the declaration so a sealing declaration's `sealed_at`
        // is exactly its row's `producer_reported_at` (C2, C7).
        let now = (shared.now)()
            .max(state.last_reported_at)
            .max(state.activity_since);
        state.last_reported_at = now;
        declared = shared.source.declare(now);
        ack = shared
            .filter_epoch
            .as_ref()
            .and_then(|epoch| epoch())
            .unwrap_or(0);
        if state.idle && state.idle_mark != mark_of(&declared) {
            state.idle = false;
            state.activity_since = now;
        }
        let mut steps: Vec<EpochDeclaration> = Vec::new();
        let accepted_current = state
            .last_accepted
            .is_some_and(|a| a.epoch == declared.current.epoch);
        if let Some(previous) = declared.previous {
            let already = state.last_accepted
                == Some(Accepted {
                    epoch: previous.epoch,
                    last_emitted: previous.last_emitted,
                    complete_through: previous.complete_through,
                    ack,
                });
            if !accepted_current
                && !already
                && ack >= state.ack_floor.get(&previous.epoch).copied().unwrap_or(0)
            {
                steps.push(previous);
            }
        }
        regressed = ack
            < state
                .ack_floor
                .get(&declared.current.epoch)
                .copied()
                .unwrap_or(0);
        if !regressed {
            steps.push(declared.current);
        }
        signals = steps
            .iter()
            .map(|step| build_signal(&state, *step, ack, now))
            .collect::<Vec<_>>();
        plan = steps;
    }
    if regressed {
        (shared.on_error)(&HeartbeatError {
            code: HeartbeatErrorCode::FilterEpochRegressed,
            detail: format!(
                "acknowledged Filter epoch {ack} is below one already sent for epoch {}",
                declared.current.epoch
            ),
        });
    }
    let reports = deliver(shared, &plan, signals, ack);
    // Only the current epoch and its predecessor can be sent again.
    let keep_previous = declared.previous.map(|p| p.epoch);
    lock(&shared.state)
        .ack_floor
        .retain(|epoch, _| *epoch == declared.current.epoch || Some(*epoch) == keep_previous);
    reports
}

fn deliver(
    shared: &Shared,
    plan: &[EpochDeclaration],
    signals: Vec<ProducerCompletenessSignal>,
    ack: u64,
) -> Vec<CompletenessReport> {
    let mut reports = Vec::with_capacity(plan.len());
    for (step, signal) in plan.iter().zip(signals) {
        if lock(&shared.state).stopped {
            break;
        }
        let outcome = (shared.send)(&signal);
        {
            let mut state = lock(&shared.state);
            // Raised whatever the outcome: a timed-out send may still have landed.
            let floor = state.ack_floor.entry(step.epoch).or_insert(0);
            *floor = (*floor).max(ack);
            if outcome.is_ok() {
                state.last_accepted = Some(Accepted {
                    epoch: step.epoch,
                    last_emitted: step.last_emitted,
                    complete_through: step.complete_through,
                    ack,
                });
            }
        }
        if let Err(detail) = &outcome {
            (shared.on_error)(&HeartbeatError {
                code: HeartbeatErrorCode::NotAccepted,
                detail: detail.clone(),
            });
        }
        reports.push(CompletenessReport {
            sequence_epoch: step.epoch,
            last_emitted: step.last_emitted,
            complete_through: step.complete_through,
            acknowledged_filter_epoch: ack,
            accepted: outcome.is_ok(),
            error: outcome.err(),
            signal,
        });
    }
    reports
}

fn build_signal(
    state: &State,
    declared: EpochDeclaration,
    ack: u64,
    now: i64,
) -> ProducerCompletenessSignal {
    let activity = if state.idle {
        SourceActivityState::IntentionallyIdle
    } else {
        SourceActivityState::Active
    };
    let unix_time = |nanos: i64| crate::model::OccurrenceTime {
        clock_domain_id: UNIX_CLOCK_DOMAIN.to_owned(),
        nanoseconds: Some(from_i64(nanos)),
        uncertainty_nanoseconds: 0,
    };
    ProducerCompletenessSignal {
        sequence_epoch: declared.epoch,
        last_emitted: Some(declared.last_emitted),
        complete_through: Some(declared.complete_through),
        producer_reported_at: Some(unix_time(now)),
        acknowledged_filter_epoch: Some(ack),
        activity: activity as i32,
        activity_since: Some(unix_time(state.activity_since)),
        attempted: Some(declared.attempted),
        predecessor_epoch: declared.predecessor_epoch,
        sealed_at: declared.sealed_at.map(unix_time),
        superseded: declared.superseded.then_some(true),
    }
}
