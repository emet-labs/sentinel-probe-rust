//! The Sequence allocator: one per source (#461).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

/// The largest Sequence Epoch or sequence number: `OTel` attributes carry them as `i64`.
pub const SEQUENCE_MAX: u64 = u64::MAX >> 1;

/// Injectable wall clock: nanoseconds since the Unix epoch.
pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

pub(crate) fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
    })
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Stable sequence error codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SequenceErrorCode {
    /// An epoch override is not above `previous_epoch`.
    EpochNotGreater,
    /// Allocation past [`SEQUENCE_MAX`]. Numbers never wrap.
    Overflow,
}

impl SequenceErrorCode {
    /// The stable token shared by every SDK (`epoch-not-greater`, `sequence-overflow`).
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::EpochNotGreater => "epoch-not-greater",
            Self::Overflow => "sequence-overflow",
        }
    }
}

/// A refused allocator construction or allocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceError {
    /// What was refused.
    pub code: SequenceErrorCode,
    /// Human-readable detail.
    pub detail: String,
}

impl fmt::Display for SequenceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sequence: {}: {}", self.code.as_str(), self.detail)
    }
}

impl std::error::Error for SequenceError {}

/// One allocated (Sequence Epoch, sequence number).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Slot {
    /// Sequence Epoch.
    pub epoch: u64,
    /// Sequence number within the epoch, starting at 1.
    pub number: u64,
}

/// Configuration of a [`SequenceAllocator`].
#[derive(Clone, Default)]
pub struct SequenceOptions {
    /// Wall clock; defaults to the system clock. Injected so no unit test reads one.
    pub now: Option<Clock>,
    /// A host-chosen first epoch. `None` derives it from the clock's Unix milliseconds.
    pub epoch: Option<u64>,
    /// The last epoch of the previous run, if the host persisted it. The new epoch is then
    /// strictly greater even when the clock stepped back. Without it a backward step across a
    /// restart cannot be detected, and Sentinel refuses the regressed epoch.
    pub previous_epoch: Option<u64>,
}

impl fmt::Debug for SequenceOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SequenceOptions")
            .field("epoch", &self.epoch)
            .field("previous_epoch", &self.previous_epoch)
            .finish_non_exhaustive()
    }
}

/// A run of contiguous slots the Event Filter dropped under one Filter epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilteredRange {
    /// First slot number.
    pub first: u64,
    /// Last slot number.
    pub last: u64,
    /// Filter epoch that dropped them.
    pub filter_epoch: u64,
}

/// What one Sequence Epoch declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EpochDeclaration {
    /// Sequence Epoch.
    pub epoch: u64,
    /// Highest allocated number.
    pub last_emitted: u64,
    /// Contiguous exported prefix.
    pub complete_through: u64,
    /// Hook entries counted before slot allocation; never below `last_emitted`.
    pub attempted: u64,
    /// The epoch this one followed, when known.
    pub predecessor_epoch: Option<u64>,
    /// Producer instant (Unix nanoseconds) of the first declaration with
    /// `complete_through == last_emitted`; `None` while the epoch is open.
    pub sealed_at: Option<i64>,
    /// True on a re-declaration of an epoch already rolled past.
    pub superseded: bool,
}

/// The current epoch's declaration, the slots the Filter dropped in it, and the final
/// declaration of the epoch before it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceDeclaration {
    /// The current epoch.
    pub current: EpochDeclaration,
    /// Filtered ranges of the current epoch.
    pub filtered: Vec<FilteredRange>,
    /// The previous epoch's final declaration, if one rolled.
    pub previous: Option<EpochDeclaration>,
}

/// What a heartbeat declares from. A [`SequenceAllocator`] is one.
pub trait DeclarationSource: Send + Sync {
    /// A read-only snapshot.
    fn declaration(&self) -> SequenceDeclaration;
    /// A snapshot for a signal; it seals the epoch when it is a close. `reported_at_nanos` is
    /// the `producer_reported_at` the signal will carry; a sealing declaration records it as
    /// `sealed_at`.
    fn declare(&self, reported_at_nanos: i64) -> SequenceDeclaration;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotState {
    InFlight,
    Exported,
    Failed,
    Filtered,
}

struct Inner {
    epoch: u64,
    last: u64,
    complete_through: u64,
    attempted: u64,
    predecessor: Option<u64>,
    sealed_at: Option<i64>,
    sealed: bool,
    states: HashMap<u64, SlotState>,
    filtered: BTreeMap<u64, u64>,
    previous: Option<EpochDeclaration>,
}

/// Hands out sequence slots for one source and tracks what became of each one.
///
/// `complete_through` never runs ahead of a successful export: it advances only over exported
/// slots, and an in-flight, failed or filtered slot blocks it. A declared close
/// (`complete_through == last_emitted` and, since the C2 amendment of 2026-11-15,
/// `attempted == last_emitted`) seals the epoch: Sentinel refuses an epoch that
/// advances after its close, so the next allocation opens `max(epoch + 1, clock Unix ms)`.
/// The roll is lazy, so an idle source keeps its closed epoch until it emits again. One mutex
/// guards everything, so an allocation and a declaration cannot interleave.
///
/// Epoch chain (ADR-0024 amendment, `formal/wire-spec.md` section 5). [`note_attempt`] is the
/// first call on every hook entry (C1): it counts the attempt before any filtering or
/// allocation and rolls a sealed epoch exactly as [`allocate`] would, so an attempt that never
/// allocates is still counted in an epoch Sentinel can read. [`DeclarationSource::declare`]
/// records `sealed_at` in the same critical section as the sealing declaration (C2); a roll
/// links the new epoch to the sealed one and keeps the sealed epoch's closing declaration for
/// re-send (C3). `attempted` is not persisted (C4). One allocator per source identity (C6);
/// the caller supplies one monotone clock for every declaration (C7).
///
/// [`note_attempt`]: SequenceAllocator::note_attempt
/// [`allocate`]: SequenceAllocator::allocate
pub struct SequenceAllocator {
    now: Clock,
    inner: Mutex<Inner>,
}

impl fmt::Debug for SequenceAllocator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = lock(&self.inner);
        f.debug_struct("SequenceAllocator")
            .field("epoch", &inner.epoch)
            .field("last", &inner.last)
            .field("complete_through", &inner.complete_through)
            .finish_non_exhaustive()
    }
}

fn clock_millis(now: &Clock) -> u64 {
    u64::try_from(now() / 1_000_000).unwrap_or(0)
}

fn successor(epoch: u64) -> Result<u64, SequenceError> {
    if epoch >= SEQUENCE_MAX {
        return Err(SequenceError {
            code: SequenceErrorCode::Overflow,
            detail: format!("epoch {epoch} has no successor"),
        });
    }
    Ok(epoch + 1)
}

impl SequenceAllocator {
    /// Builds an allocator. An `epoch` override that is not above `previous_epoch` is refused
    /// with [`SequenceErrorCode::EpochNotGreater`].
    pub fn new(options: SequenceOptions) -> Result<Self, SequenceError> {
        let now = options.now.unwrap_or_else(system_clock);
        let epoch = match (options.epoch, options.previous_epoch) {
            (Some(epoch), Some(previous)) if epoch <= previous => {
                return Err(SequenceError {
                    code: SequenceErrorCode::EpochNotGreater,
                    detail: format!(
                        "epoch {epoch} is not greater than the previous epoch {previous}"
                    ),
                })
            }
            (Some(epoch), _) => epoch,
            (None, Some(previous)) => clock_millis(&now).max(successor(previous)?),
            (None, None) => clock_millis(&now),
        };
        if epoch > SEQUENCE_MAX {
            return Err(SequenceError {
                code: SequenceErrorCode::Overflow,
                detail: format!("epoch {epoch} is above {SEQUENCE_MAX}"),
            });
        }
        Ok(Self {
            now,
            inner: Mutex::new(Inner {
                epoch,
                last: 0,
                complete_through: 0,
                attempted: 0,
                // C4: a persisted previous epoch was not sealed by this process; an absent one
                // is an unknown predecessor, never a guessed one.
                predecessor: options.previous_epoch,
                sealed_at: None,
                sealed: false,
                states: HashMap::new(),
                filtered: BTreeMap::new(),
                previous: None,
            }),
        })
    }

    /// Counts one hook entry (C1). Call it first on every hook entry, before any filtering,
    /// sampling, serialization or [`allocate`](Self::allocate). If the epoch is sealed it
    /// performs the roll `allocate` would, so the attempt lands in an epoch Sentinel can read;
    /// if that roll is impossible (epoch overflow) the attempt is still counted, in the sealed
    /// epoch, which Sentinel then reads as unjudged. `allocate` never counts an attempt.
    pub fn note_attempt(&self) {
        let mut inner = lock(&self.inner);
        if inner.sealed {
            let _ = Self::roll(&mut inner, &self.now);
        }
        inner.attempted = inner.attempted.saturating_add(1).min(SEQUENCE_MAX);
    }

    /// Opens the epoch after the sealed one, keeping the sealed epoch's closing declaration.
    fn roll(inner: &mut Inner, now: &Clock) -> Result<(), SequenceError> {
        let next = successor(inner.epoch)?;
        inner.previous = Some(EpochDeclaration {
            epoch: inner.epoch,
            last_emitted: inner.last,
            complete_through: inner.complete_through,
            attempted: inner.attempted.max(inner.last),
            predecessor_epoch: inner.predecessor,
            sealed_at: inner.sealed_at,
            superseded: true,
        });
        inner.predecessor = Some(inner.epoch);
        inner.epoch = next.max(clock_millis(now));
        inner.last = 0;
        inner.complete_through = 0;
        inner.attempted = 0;
        inner.sealed_at = None;
        inner.sealed = false;
        inner.states.clear();
        inner.filtered.clear();
        Ok(())
    }

    /// The next slot, first opening a new epoch if the current one is sealed.
    pub fn allocate(&self) -> Result<Slot, SequenceError> {
        let mut inner = lock(&self.inner);
        if inner.sealed {
            Self::roll(&mut inner, &self.now)?;
        }
        if inner.last >= SEQUENCE_MAX {
            return Err(SequenceError {
                code: SequenceErrorCode::Overflow,
                detail: format!("sequence numbers in epoch {} are exhausted", inner.epoch),
            });
        }
        inner.last += 1;
        let number = inner.last;
        inner.states.insert(number, SlotState::InFlight);
        Ok(Slot {
            epoch: inner.epoch,
            number,
        })
    }

    fn pending(inner: &Inner, slot: Slot) -> Option<SlotState> {
        if slot.epoch != inner.epoch
            || slot.number <= inner.complete_through
            || slot.number > inner.last
        {
            return None;
        }
        inner.states.get(&slot.number).copied()
    }

    /// Records that the slot's Event reached Sentinel: HTTP 2xx and zero rejected spans. A
    /// failed slot may still be marked exported.
    pub fn mark_exported(&self, slot: Slot) {
        let mut inner = lock(&self.inner);
        if matches!(
            Self::pending(&inner, slot),
            Some(SlotState::InFlight | SlotState::Failed)
        ) {
            inner.states.insert(slot.number, SlotState::Exported);
            while inner.states.get(&(inner.complete_through + 1)) == Some(&SlotState::Exported) {
                inner.complete_through += 1;
                let through = inner.complete_through;
                inner.states.remove(&through);
            }
        }
    }

    /// Records that the slot's export failed. It is not retried here.
    pub fn mark_failed(&self, slot: Slot) {
        let mut inner = lock(&self.inner);
        if Self::pending(&inner, slot) == Some(SlotState::InFlight) {
            inner.states.insert(slot.number, SlotState::Failed);
        }
    }

    /// Records that the Event Filter dropped the slot's Event under `filter_epoch`.
    pub fn mark_filtered(&self, slot: Slot, filter_epoch: u64) {
        let mut inner = lock(&self.inner);
        if Self::pending(&inner, slot) == Some(SlotState::InFlight) {
            inner.states.insert(slot.number, SlotState::Filtered);
            inner.filtered.insert(slot.number, filter_epoch);
        }
    }

    /// The current Sequence Epoch.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        lock(&self.inner).epoch
    }

    /// The highest number allocated in the current epoch.
    #[must_use]
    pub fn highest_allocated(&self) -> u64 {
        lock(&self.inner).last
    }

    fn declaration_of(inner: &Inner) -> SequenceDeclaration {
        let mut ranges: Vec<FilteredRange> = Vec::new();
        for (&number, &filter_epoch) in &inner.filtered {
            match ranges.last_mut() {
                Some(range) if range.last + 1 == number && range.filter_epoch == filter_epoch => {
                    range.last = number;
                }
                _ => ranges.push(FilteredRange {
                    first: number,
                    last: number,
                    filter_epoch,
                }),
            }
        }
        SequenceDeclaration {
            current: EpochDeclaration {
                epoch: inner.epoch,
                last_emitted: inner.last,
                complete_through: inner.complete_through,
                // A slot taken without a note_attempt still counts as handed to the SDK.
                attempted: inner.attempted.max(inner.last),
                predecessor_epoch: inner.predecessor,
                sealed_at: inner.sealed_at,
                superseded: false,
            },
            filtered: ranges,
            previous: inner.previous,
        }
    }
}

impl DeclarationSource for SequenceAllocator {
    fn declaration(&self) -> SequenceDeclaration {
        Self::declaration_of(&lock(&self.inner))
    }

    fn declare(&self, reported_at_nanos: i64) -> SequenceDeclaration {
        let mut inner = lock(&self.inner);
        // C2 (amended): seal only when attempted == last_emitted, so a heartbeat between
        // note_attempt and allocate of one hook entry leaves the epoch open.
        if inner.complete_through == inner.last && inner.attempted.max(inner.last) == inner.last {
            // C2: set once, in the same critical section as the sealing declaration.
            inner.sealed_at.get_or_insert(reported_at_nanos);
            inner.sealed = true;
        }
        Self::declaration_of(&inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(ms: i64) -> SequenceOptions {
        SequenceOptions {
            now: Some(Arc::new(move || ms * 1_000_000)),
            ..SequenceOptions::default()
        }
    }

    #[test]
    fn complete_through_follows_the_contiguous_exported_prefix() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        let s: Vec<Slot> = (0..3).map(|_| a.allocate().unwrap()).collect();
        a.mark_exported(s[2]);
        assert_eq!(a.declaration().current.complete_through, 0);
        a.mark_exported(s[0]);
        assert_eq!(a.declaration().current.complete_through, 1);
        a.mark_exported(s[1]);
        assert_eq!(a.declaration().current.complete_through, 3);
    }

    #[test]
    fn a_failed_slot_stalls_until_it_is_exported_later() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        let (one, two) = (a.allocate().unwrap(), a.allocate().unwrap());
        a.mark_failed(one);
        a.mark_exported(two);
        assert_eq!(a.declaration().current.complete_through, 0);
        a.mark_exported(one);
        assert_eq!(a.declaration().current.complete_through, 2);
    }

    #[test]
    fn a_close_seals_and_the_next_allocation_opens_a_greater_epoch() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        let slot = a.allocate().unwrap();
        a.mark_exported(slot);
        let closed = a.declare(0);
        assert_eq!(closed.current.complete_through, closed.current.last_emitted);
        let next = a.allocate().unwrap();
        assert!(next.epoch > slot.epoch);
        assert_eq!(next.number, 1);
        assert_eq!(a.declaration().previous.map(|p| p.epoch), Some(slot.epoch));
    }

    #[test]
    fn restart_epoch_is_strictly_greater_than_the_previous() {
        let behind = SequenceAllocator::new(SequenceOptions {
            previous_epoch: Some(5000),
            ..at(1000)
        })
        .unwrap();
        assert_eq!(behind.epoch(), 5001);
        let refused = SequenceAllocator::new(SequenceOptions {
            epoch: Some(5000),
            previous_epoch: Some(5000),
            ..at(1000)
        });
        assert_eq!(
            refused.unwrap_err().code,
            SequenceErrorCode::EpochNotGreater
        );
    }

    #[test]
    fn a_roll_links_the_predecessor_and_keeps_the_closing_declaration() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.note_attempt();
        let first = a.allocate().unwrap();
        a.mark_exported(first);
        let closed = a.declare(1_000);
        assert_eq!(closed.current.sealed_at, Some(1_000));
        assert_eq!(closed.current.predecessor_epoch, None);
        a.note_attempt();
        let second = a.allocate().unwrap();
        assert!(second.epoch > first.epoch);
        let d = a.declaration();
        assert_eq!(d.current.predecessor_epoch, Some(first.epoch));
        assert_eq!((d.current.sealed_at, d.current.superseded), (None, false));
        let p = d.previous.unwrap();
        assert!(p.superseded);
        assert_eq!(
            (p.epoch, p.sealed_at, p.predecessor_epoch, p.attempted),
            (first.epoch, Some(1_000), None, 1)
        );
        a.mark_exported(second);
        a.declare(2_000);
        a.note_attempt();
        let third = a.allocate().unwrap();
        let chain = a.declaration();
        assert_eq!(chain.current.predecessor_epoch, Some(second.epoch));
        assert_eq!(chain.previous.unwrap().predecessor_epoch, Some(first.epoch));
        assert!(third.epoch > second.epoch);
    }

    #[test]
    fn a_resend_returns_the_original_values_every_time() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.note_attempt();
        let slot = a.allocate().unwrap();
        a.mark_exported(slot);
        a.declare(1_000);
        a.declare(9_000); // an idle re-declaration must not move sealed_at
        a.note_attempt();
        a.allocate().unwrap();
        for i in 0..3 {
            a.declare(10_000 + i);
            let p = a.declaration().previous.unwrap();
            assert_eq!(p.sealed_at, Some(1_000));
            assert_eq!((p.attempted, p.last_emitted, p.complete_through), (1, 1, 1));
            assert!(p.superseded);
        }
    }

    #[test]
    fn sealed_at_is_constant_across_idle_redeclarations_and_absent_while_open() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        assert_eq!(a.declare(5).current.sealed_at, Some(5));
        for at in [10, 20, 30] {
            assert_eq!(a.declare(at).current.sealed_at, Some(5));
        }
        let open = SequenceAllocator::new(at(1000)).unwrap();
        open.note_attempt();
        open.allocate().unwrap();
        assert_eq!(open.declare(7).current.sealed_at, None);
    }

    #[test]
    fn attempted_counts_hook_entries_before_allocation_and_allocate_never_counts() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.note_attempt();
        a.allocate().unwrap();
        a.note_attempt(); // fails before allocate: a lost attempt
        a.note_attempt();
        let d = a.declaration().current;
        assert_eq!((d.last_emitted, d.attempted), (1, 3));
        assert!(d.attempted > d.last_emitted);
        a.allocate().unwrap();
        assert_eq!(a.declaration().current.attempted, 3);
    }

    #[test]
    fn a_lost_attempt_across_a_seal_rolls_and_counts_in_the_new_epoch() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.note_attempt();
        let slot = a.allocate().unwrap();
        a.mark_exported(slot);
        a.declare(1_000);
        a.note_attempt(); // rolls like allocate would; allocate never follows
        let d = a.declaration();
        assert!(d.current.epoch > slot.epoch);
        assert_eq!((d.current.last_emitted, d.current.attempted), (0, 1));
        assert_eq!(d.current.predecessor_epoch, Some(slot.epoch));
        let p = d.previous.unwrap();
        assert_eq!(
            (p.attempted, p.last_emitted, p.sealed_at),
            (1, 1, Some(1_000))
        );
    }

    // C2 amended 2026-11-15: an epoch seals only when attempted == last_emitted.

    #[test]
    fn a_heartbeat_between_note_attempt_and_allocate_does_not_seal() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.note_attempt(); // hook entry begun, allocate pending
        let during = a.declare(1_000).current;
        assert_eq!(during.sealed_at, None);
        assert_eq!(
            (
                during.last_emitted,
                during.complete_through,
                during.attempted
            ),
            (0, 0, 1)
        );
        let slot = a.allocate().unwrap();
        assert_eq!(slot.epoch, during.epoch);
        assert_eq!(a.declare(2_000).current.sealed_at, None);
    }

    #[test]
    fn the_epoch_stays_open_with_complete_through_equal_last_while_attempted_is_above_last() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.note_attempt();
        let first = a.allocate().unwrap();
        a.note_attempt(); // second entry pending
        a.mark_exported(first);
        let open = a.declare(1_000).current;
        assert_eq!(
            (open.last_emitted, open.complete_through, open.attempted),
            (1, 1, 2)
        );
        assert_eq!(open.sealed_at, None);
        let second = a.allocate().unwrap();
        assert_eq!((second.epoch, second.number), (first.epoch, 2));
        a.mark_exported(second);
        // The first declaration after the pending allocate completes seals.
        let closed = a.declare(3_000).current;
        assert_eq!(closed.sealed_at, Some(3_000));
        assert_eq!(closed.attempted, closed.last_emitted);
    }

    #[test]
    fn a_lost_attempt_keeps_the_epoch_open_so_a_sealed_epoch_never_has_attempted_above_last() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.note_attempt();
        let slot = a.allocate().unwrap();
        a.note_attempt(); // fails before allocate, forever
        a.mark_exported(slot);
        for i in 0..3 {
            let d = a.declare(1_000 + i).current;
            assert_eq!(d.sealed_at, None);
            assert!(d.attempted > d.last_emitted);
        }
    }

    #[test]
    fn an_idle_epoch_with_no_attempts_still_seals() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        assert_eq!(a.declare(5).current.sealed_at, Some(5));
    }

    #[test]
    fn restart_sets_the_predecessor_only_when_previous_epoch_is_persisted() {
        let with = SequenceAllocator::new(SequenceOptions {
            previous_epoch: Some(500),
            ..at(1000)
        })
        .unwrap();
        assert_eq!(with.declaration().current.predecessor_epoch, Some(500));
        let without = SequenceAllocator::new(at(1000)).unwrap();
        assert_eq!(without.declaration().current.predecessor_epoch, None);
        // C4: attempted does not survive a restart.
        let old = SequenceAllocator::new(at(1000)).unwrap();
        old.note_attempt();
        old.note_attempt();
        let restarted = SequenceAllocator::new(SequenceOptions {
            previous_epoch: Some(old.epoch()),
            ..at(1000)
        })
        .unwrap();
        assert_eq!(restarted.declaration().current.attempted, 0);
    }

    #[test]
    fn attempted_never_falls_below_last_emitted_and_counts_without_a_successor_epoch() {
        let a = SequenceAllocator::new(at(1000)).unwrap();
        a.allocate().unwrap(); // a host-reserved slot, no note_attempt
        let d = a.declaration().current;
        assert!(d.attempted >= d.last_emitted);
        let exhausted = SequenceAllocator::new(SequenceOptions {
            epoch: Some(SEQUENCE_MAX),
            ..at(1000)
        })
        .unwrap();
        exhausted.declare(1);
        exhausted.note_attempt();
        assert_eq!(exhausted.declaration().current.attempted, 1);
    }

    #[test]
    fn concurrent_attempts_and_declarations_keep_the_invariants() {
        let a = Arc::new(SequenceAllocator::new(at(1000)).unwrap());
        let workers: Vec<_> = (0..6)
            .map(|_| {
                let a = Arc::clone(&a);
                std::thread::spawn(move || {
                    for i in 0..300_i64 {
                        a.note_attempt();
                        if i % 3 != 0 {
                            if let Ok(slot) = a.allocate() {
                                a.mark_exported(slot);
                            }
                        }
                        let d = a.declare(i).current;
                        assert!(d.attempted >= d.last_emitted);
                        assert!(d.sealed_at.is_none() || d.complete_through == d.last_emitted);
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().unwrap();
        }
    }

    #[test]
    fn numbers_never_wrap() {
        let a = SequenceAllocator::new(at(1)).unwrap();
        lock(&a.inner).last = SEQUENCE_MAX;
        assert_eq!(a.allocate().unwrap_err().code, SequenceErrorCode::Overflow);
    }
}
