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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochDeclaration {
    /// Sequence Epoch.
    pub epoch: u64,
    /// Highest allocated number.
    pub last_emitted: u64,
    /// Contiguous exported prefix.
    pub complete_through: u64,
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
    /// A snapshot for a signal; it seals the epoch when it is a close.
    fn declare(&self) -> SequenceDeclaration;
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
    sealed: bool,
    states: HashMap<u64, SlotState>,
    filtered: BTreeMap<u64, u64>,
    previous: Option<EpochDeclaration>,
}

/// Hands out sequence slots for one source and tracks what became of each one.
///
/// `complete_through` never runs ahead of a successful export: it advances only over exported
/// slots, and an in-flight, failed or filtered slot blocks it. A declared close
/// (`complete_through == last_emitted`) seals the epoch: Sentinel refuses an epoch that
/// advances after its close, so the next allocation opens `max(epoch + 1, clock Unix ms)`.
/// The roll is lazy, so an idle source keeps its closed epoch until it emits again. One mutex
/// guards everything, so an allocation and a declaration cannot interleave.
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
                sealed: false,
                states: HashMap::new(),
                filtered: BTreeMap::new(),
                previous: None,
            }),
        })
    }

    /// The next slot, first opening a new epoch if the current one is sealed.
    pub fn allocate(&self) -> Result<Slot, SequenceError> {
        let mut inner = lock(&self.inner);
        if inner.sealed {
            let next = successor(inner.epoch)?;
            inner.previous = Some(EpochDeclaration {
                epoch: inner.epoch,
                last_emitted: inner.last,
                complete_through: inner.complete_through,
            });
            inner.epoch = next.max(clock_millis(&self.now));
            inner.last = 0;
            inner.complete_through = 0;
            inner.sealed = false;
            inner.states.clear();
            inner.filtered.clear();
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

    fn declare(&self) -> SequenceDeclaration {
        let mut inner = lock(&self.inner);
        let declared = Self::declaration_of(&inner);
        if inner.complete_through == inner.last {
            inner.sealed = true;
        }
        declared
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
        let closed = a.declare();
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
    fn numbers_never_wrap() {
        let a = SequenceAllocator::new(at(1)).unwrap();
        lock(&a.inner).last = SEQUENCE_MAX;
        assert_eq!(a.allocate().unwrap_err().code, SequenceErrorCode::Overflow);
    }
}
