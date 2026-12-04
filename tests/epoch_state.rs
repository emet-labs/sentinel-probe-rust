//! The epoch state file carries a sealed epoch across a restart (EME-490).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use sentinel_probe_sdk::{
    save_sealed_epoch, take_sealed_epoch, CompletenessHeartbeat, DeclarationSource,
    HeartbeatConfig, SequenceAllocator, SequenceOptions,
};

struct Run {
    epoch: u64,
    predecessor: Option<u64>,
    saved: bool,
}

fn heartbeat(sequence: &Arc<SequenceAllocator>, accept: bool) -> CompletenessHeartbeat {
    let source: Arc<dyn DeclarationSource> = Arc::clone(sequence) as Arc<dyn DeclarationSource>;
    CompletenessHeartbeat::start(HeartbeatConfig {
        source: Some(source),
        send: Some(Arc::new(move |_| {
            if accept {
                Ok(())
            } else {
                Err("refused".to_owned())
            }
        })),
        manual: true,
        ..HeartbeatConfig::default()
    })
    .unwrap()
}

/// One process lifetime: take the state, emit one Event, shut down.
fn run(path: &Path, accept: bool) -> Run {
    let predecessor = take_sealed_epoch(path).unwrap();
    let sequence = Arc::new(
        SequenceAllocator::new(SequenceOptions {
            previous_epoch: predecessor,
            ..SequenceOptions::default()
        })
        .unwrap(),
    );
    let heartbeat = heartbeat(&sequence, accept);
    sequence.mark_exported(sequence.allocate().unwrap());
    let epoch = sequence.declaration().current.epoch;
    let reports = heartbeat.shutdown();
    let saved = save_sealed_epoch(path, &sequence.declaration(), &reports).unwrap();
    Run {
        epoch,
        predecessor,
        saved,
    }
}

fn scratch(name: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "sentinel-epoch-state-{name}-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&directory).unwrap();
    directory
}

#[test]
fn an_accepted_sealed_epoch_is_carried_into_the_next_run_once() {
    let directory = scratch("carry");
    let path = directory.join("epoch");

    let first = run(&path, true);
    assert_eq!((first.predecessor, first.saved), (None, true));

    // Sentinel refuses the next run's close: nothing is left to claim.
    let second = run(&path, false);
    assert_eq!(second.predecessor, Some(first.epoch));
    assert!(second.epoch > first.epoch && !second.saved);
    assert!(!path.exists());

    assert_eq!(run(&path, true).predecessor, None);
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn an_epoch_with_an_unexported_slot_is_not_saved() {
    let directory = scratch("open");
    let path = directory.join("epoch");
    let sequence = Arc::new(SequenceAllocator::new(SequenceOptions::default()).unwrap());
    let heartbeat = heartbeat(&sequence, true);
    let _unexported = sequence.allocate().unwrap();
    let reports = heartbeat.shutdown();

    assert!(!save_sealed_epoch(&path, &sequence.declaration(), &reports).unwrap());
    assert!(!path.exists());
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn an_unreadable_file_is_refused_and_removed() {
    let directory = scratch("unreadable");
    let path = directory.join("epoch");
    std::fs::write(&path, "0\n").unwrap();

    let error = take_sealed_epoch(&path).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
    assert_eq!(take_sealed_epoch(&path).unwrap(), None);
    std::fs::remove_dir_all(directory).unwrap();
}
