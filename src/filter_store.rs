//! The held Event Filter and its acknowledged epoch.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use prost::Message;

use crate::model::EventFilter;

/// Holds the current [`EventFilter`] for the Probe's source and tracks the acknowledged epoch.
///
/// Reference-swap semantics: [`set`](Self::set) replaces the held `Arc` and
/// [`get`](Self::get) returns that stable `Arc`, so a caller that snapshots the filter once
/// for an emit-and-enforce flow holds a consistent view even if a push lands mid-flow. All
/// methods are safe for concurrent use.
///
/// # Persistence
///
/// With [`persisted`](Self::persisted) the latest applied Filter is written atomically (temp
/// file, then rename) as it arrives and read back at construction, so a restarted Probe
/// acknowledges its last Filter epoch before Sentinel pushes again. A missing, unreadable or
/// undecodable file restores nothing; a failed write keeps the in-memory Filter and is
/// reported through [`last_persist_error`](Self::last_persist_error).
#[derive(Debug, Default)]
pub struct FilterStore {
    current: RwLock<Option<Arc<EventFilter>>>,
    persist_path: Option<PathBuf>,
    persist_error: RwLock<Option<String>>,
}

fn replaces(held: Option<u64>, offered: Option<u64>) -> bool {
    match (held, offered) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(held), Some(offered)) => offered > held,
    }
}

impl FilterStore {
    /// An empty store, optionally seeded with a filter restored from a local cache.
    #[must_use]
    pub fn new(initial: Option<EventFilter>) -> Self {
        Self {
            current: RwLock::new(initial.map(Arc::new)),
            ..Self::default()
        }
    }

    /// A store that persists every applied Filter to `path` and restores from it now.
    #[must_use]
    pub fn persisted(path: impl Into<PathBuf>) -> Self {
        let path = path.into();
        let restored = fs::read(&path)
            .ok()
            .and_then(|bytes| EventFilter::decode(bytes.as_slice()).ok());
        Self {
            current: RwLock::new(restored.map(Arc::new)),
            persist_path: Some(path),
            persist_error: RwLock::new(None),
        }
    }

    /// The held Filter, or `None` before the first push.
    #[must_use]
    pub fn get(&self) -> Option<Arc<EventFilter>> {
        self.current
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The held Filter's epoch. `None` means absent (no Filter, or one without an epoch), not
    /// zero: epoch 0 is a legitimate epoch and is returned as `Some(0)`.
    #[must_use]
    pub fn epoch(&self) -> Option<u64> {
        self.get().and_then(|f| f.epoch)
    }

    /// Swaps in a new filter under the epoch order, reporting whether the store changed.
    ///
    /// - Nothing held: any filter applies, including epoch 0 and an epoch-less one.
    /// - Held without an epoch: a filter with an epoch replaces it; an epoch-less one is a no-op.
    /// - Held with an epoch: only a strictly greater epoch replaces it. An equal epoch is the
    ///   ordinary at-least-once re-delivery and is a no-op; a lower or absent epoch is refused,
    ///   so a reordered or replayed push never downgrades the filter or the acknowledged epoch.
    pub fn set(&self, filter: EventFilter) -> bool {
        let offered = filter.epoch;
        let arc = {
            let mut held = self
                .current
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(current) = held.as_ref() {
                if !replaces(current.epoch, offered) {
                    return false;
                }
            }
            let arc = Arc::new(filter);
            *held = Some(Arc::clone(&arc));
            arc
        };
        if let Some(path) = &self.persist_path {
            let outcome = persist(path, &arc);
            *self
                .persist_error
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                outcome.err().map(|e| e.to_string());
        }
        true
    }

    /// Whether an announced epoch is strictly newer than the held one. No epoch held means
    /// refresh; no announced epoch means there is nothing to compare, so do not.
    #[must_use]
    pub fn should_refresh(&self, announced: Option<u64>) -> bool {
        match (self.epoch(), announced) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(held), Some(new)) => new > held,
        }
    }

    /// The error of the most recent persistence attempt, if it failed.
    #[must_use]
    pub fn last_persist_error(&self) -> Option<String> {
        self.persist_error
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

fn persist(path: &Path, filter: &EventFilter) -> std::io::Result<()> {
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        fs::create_dir_all(dir)?;
    }
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let mut file = fs::File::create(&tmp)?;
    file.write_all(&filter.encode_to_vec())?;
    file.sync_all()?;
    fs::rename(&tmp, path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(epoch: Option<u64>) -> EventFilter {
        EventFilter {
            epoch,
            ..EventFilter::default()
        }
    }

    #[test]
    fn epoch_order() {
        let s = FilterStore::default();
        assert!(s.should_refresh(None));
        assert!(s.set(at(Some(0))));
        assert_eq!(s.epoch(), Some(0));
        assert!(!s.set(at(Some(0))));
        assert!(!s.set(at(None)));
        assert!(s.set(at(Some(5))));
        assert!(!s.set(at(Some(4))));
        assert!(!s.should_refresh(Some(5)));
        assert!(s.should_refresh(Some(6)));
        assert!(!s.should_refresh(None));
    }

    #[test]
    fn a_held_epochless_filter_is_replaced_by_any_epoch() {
        let s = FilterStore::new(Some(at(None)));
        assert_eq!(s.epoch(), None);
        assert!(!s.set(at(None)));
        assert!(s.set(at(Some(0))));
    }

    #[test]
    fn persisted_filter_survives_a_restart() {
        let dir = std::env::temp_dir().join(format!("sentinel-probe-fs-{}", fastrand::u64(..)));
        let path = dir.join("nested").join("filter.pb");
        let first = FilterStore::persisted(&path);
        assert!(first.get().is_none());
        assert!(first.set(at(Some(7))));
        assert!(first.last_persist_error().is_none());
        drop(first);
        let second = FilterStore::persisted(&path);
        assert_eq!(second.epoch(), Some(7));
        // A refused (older) push is not persisted over the newer one.
        assert!(!second.set(at(Some(3))));
        assert_eq!(FilterStore::persisted(&path).epoch(), Some(7));
        std::fs::write(&path, b"\xff\xff garbage").unwrap();
        assert!(FilterStore::persisted(&path).get().is_none());
        let _ = std::fs::remove_dir_all(dir);
    }
}
