//! The epoch-chain fields (wire fields 8-11, ADR-0024 amendment, `formal/wire-spec.md`)
//! through the real `SequenceAllocator` and `CompletenessHeartbeat`.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use sentinel_probe_sdk::model::{OccurrenceTime, ProducerCompletenessSignal};
use sentinel_probe_sdk::{
    to_i128, CompletenessHeartbeat, DeclarationSource, HeartbeatConfig, SequenceAllocator,
    SequenceOptions,
};

const START_MS: i64 = 1_794_000_000_000;

struct Rig {
    clock: Arc<AtomicI64>,
    sent: Arc<Mutex<Vec<ProducerCompletenessSignal>>>,
    refuse_first: Arc<Mutex<bool>>,
    sequence: Arc<SequenceAllocator>,
    heartbeat: CompletenessHeartbeat,
}

fn rig() -> Rig {
    let clock = Arc::new(AtomicI64::new(START_MS * 1_000_000));
    let sent = Arc::new(Mutex::new(Vec::new()));
    let refuse_first = Arc::new(Mutex::new(false));
    let now = Arc::clone(&clock);
    let sequence = Arc::new(
        SequenceAllocator::new(SequenceOptions {
            now: Some(Arc::new(move || now.load(Ordering::SeqCst))),
            ..SequenceOptions::default()
        })
        .unwrap(),
    );
    let (send_sent, send_refuse) = (Arc::clone(&sent), Arc::clone(&refuse_first));
    let now = Arc::clone(&clock);
    let source: Arc<dyn DeclarationSource> = Arc::clone(&sequence) as Arc<dyn DeclarationSource>;
    let heartbeat = CompletenessHeartbeat::start(HeartbeatConfig {
        source: Some(source),
        send: Some(Arc::new(move |signal| {
            let mut sent = send_sent.lock().unwrap();
            sent.push(signal.clone());
            let mut refuse = send_refuse.lock().unwrap();
            if *refuse && sent.len() == 1 {
                *refuse = false;
                return Err("refused".to_owned());
            }
            Ok(())
        })),
        now: Some(Arc::new(move || now.load(Ordering::SeqCst))),
        manual: true,
        ..HeartbeatConfig::default()
    })
    .unwrap();
    Rig {
        clock,
        sent,
        refuse_first,
        sequence,
        heartbeat,
    }
}

fn nanos(time: Option<&OccurrenceTime>) -> i64 {
    i64::try_from(to_i128(time.unwrap().nanoseconds.as_ref().unwrap())).unwrap()
}

#[test]
fn the_heartbeat_emits_the_four_epoch_chain_fields() {
    let r = rig();
    r.sequence.note_attempt();
    let slot = r.sequence.allocate().unwrap();
    let _ = r.heartbeat.report();
    let open = r.sent.lock().unwrap()[0].clone();
    assert_eq!(open.attempted, Some(1));
    assert_eq!(open.last_emitted, Some(1));
    assert!(
        open.sealed_at.is_none() && open.superseded.is_none() && open.predecessor_epoch.is_none()
    );
    r.sequence.mark_exported(slot);
    r.sent.lock().unwrap().clear();
    let _ = r.heartbeat.report();
    let closed = r.sent.lock().unwrap()[0].clone();
    assert_eq!(
        nanos(closed.sealed_at.as_ref()),
        nanos(closed.producer_reported_at.as_ref())
    );
    assert_eq!(closed.attempted, Some(1));
}

// C2 amended: a heartbeat between note_attempt and allocate, and a lost attempt, never seal.
#[test]
fn a_heartbeat_never_seals_an_epoch_with_attempted_above_last_emitted() {
    let r = rig();
    r.sequence.note_attempt(); // allocate pending
    let _ = r.heartbeat.report();
    let row = r.sent.lock().unwrap()[0].clone();
    assert!(row.sealed_at.is_none());
    assert_eq!(
        (row.attempted, row.last_emitted, row.complete_through),
        (Some(1), Some(0), Some(0))
    );
    let slot = r.sequence.allocate().unwrap();
    r.sequence.note_attempt(); // a hook entry that never reaches allocate
    r.sequence.mark_exported(slot);
    r.sent.lock().unwrap().clear();
    let _ = r.heartbeat.report();
    let row = r.sent.lock().unwrap()[0].clone();
    assert!(row.sealed_at.is_none());
    assert_eq!((row.attempted, row.complete_through), (Some(2), Some(1)));
}

#[test]
fn a_resend_of_a_rolled_epoch_is_superseded_and_keeps_its_original_instant() {
    let r = rig();
    *r.refuse_first.lock().unwrap() = true;
    r.sequence.note_attempt();
    let slot = r.sequence.allocate().unwrap();
    r.sequence.mark_exported(slot);
    let _ = r.heartbeat.report(); // the closing row, refused
    let closing = r.sent.lock().unwrap()[0].clone();
    let sealed_at = nanos(closing.sealed_at.as_ref());
    r.clock.fetch_add(5_000_000_000, Ordering::SeqCst);
    r.sequence.note_attempt(); // C1: rolls
    r.sequence.allocate().unwrap();
    r.sent.lock().unwrap().clear();
    let _ = r.heartbeat.report();
    let sent = r.sent.lock().unwrap().clone();
    assert_eq!(sent.len(), 2, "the previous re-send, then the current row");
    let (resend, current) = (&sent[0], &sent[1]);
    assert_eq!(resend.superseded, Some(true));
    assert_eq!(nanos(resend.sealed_at.as_ref()), sealed_at);
    assert!(nanos(resend.producer_reported_at.as_ref()) > sealed_at);
    assert_eq!(
        (
            resend.attempted,
            resend.last_emitted,
            resend.complete_through
        ),
        (
            closing.attempted,
            closing.last_emitted,
            closing.complete_through
        )
    );
    assert_eq!(resend.predecessor_epoch, closing.predecessor_epoch);
    assert_eq!(current.superseded, None);
    assert_eq!(current.predecessor_epoch, Some(resend.sequence_epoch));
    // C7: the producer clock never steps backwards across rows.
    assert!(
        nanos(current.producer_reported_at.as_ref()) >= nanos(resend.producer_reported_at.as_ref())
    );
    assert!(sealed_at <= nanos(current.producer_reported_at.as_ref()));
}

#[test]
fn sealed_at_survives_a_clock_step_back() {
    let r = rig();
    let _ = r.heartbeat.report();
    r.clock.fetch_sub(60_000_000_000, Ordering::SeqCst);
    let _ = r.heartbeat.report();
    let sent = r.sent.lock().unwrap().clone();
    let (a, b) = (&sent[0], &sent[1]);
    assert_eq!(
        nanos(a.sealed_at.as_ref()),
        nanos(a.producer_reported_at.as_ref())
    );
    assert_eq!(nanos(b.sealed_at.as_ref()), nanos(a.sealed_at.as_ref()));
    assert!(nanos(b.producer_reported_at.as_ref()) >= nanos(a.producer_reported_at.as_ref()));
}

#[test]
fn a_signal_without_the_chain_fields_stays_absent_on_the_wire() {
    use prost::Message;
    // What a Probe without the feature sends: Sentinel reads it as legacy, never as zero.
    let legacy = ProducerCompletenessSignal {
        sequence_epoch: 1,
        last_emitted: Some(0),
        ..ProducerCompletenessSignal::default()
    };
    let decoded = ProducerCompletenessSignal::decode(legacy.encode_to_vec().as_slice()).unwrap();
    assert!(decoded.attempted.is_none() && decoded.predecessor_epoch.is_none());
    assert!(decoded.sealed_at.is_none() && decoded.superseded.is_none());
}
