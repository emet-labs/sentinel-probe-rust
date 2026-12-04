//! Keeps the sealed Sequence Epoch of one run for the next one, so a clean restart declares
//! it as its predecessor and needs no `rearm-activation` (EME-490).
//!
//! Use one file per source and process, on storage that outlives the process, and delete it
//! if Sentinel's store is reset.

use std::fs;
use std::io::{self, Write as _};
use std::path::{Path, PathBuf};

use crate::{CompletenessReport, SequenceDeclaration};

/// Reads and removes the file at `path`; pass the result as
/// [`SequenceOptions::previous_epoch`](crate::SequenceOptions::previous_epoch).
///
/// `Ok(None)` when there is no file. On an error the run claims no predecessor.
pub fn take_sealed_epoch(path: impl AsRef<Path>) -> io::Result<Option<u64>> {
    let path = path.as_ref();
    let content = match fs::read(path) {
        Ok(content) => content,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    // Removed before use: a claim that cannot be consumed is not made.
    fs::remove_file(path)?;
    parse(&content).map(Some).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unreadable epoch state file {}", path.display()),
        )
    })
}

/// Writes the current epoch to `path` if its close was accepted, and reports whether it wrote.
///
/// The epoch must be sealed with `attempted == last_emitted == complete_through`, and
/// `reports`, the result of [`CompletenessHeartbeat::shutdown`](crate::CompletenessHeartbeat::shutdown),
/// must show that Sentinel accepted that close. Call it after the span exporter has shut down,
/// with the allocator's declaration from after that.
pub fn save_sealed_epoch(
    path: impl AsRef<Path>,
    declared: &SequenceDeclaration,
    reports: &[CompletenessReport],
) -> io::Result<bool> {
    let current = &declared.current;
    let sealed = current.sealed_at.is_some()
        && current.complete_through == current.last_emitted
        && current.attempted == current.last_emitted;
    let closed = reports.iter().any(|report| {
        report.sequence_epoch == current.epoch && report.complete_through == current.last_emitted
    });
    if !(sealed && closed && reports.iter().all(|report| report.accepted)) {
        return Ok(false);
    }
    let path = path.as_ref();
    let mut temporary = path.as_os_str().to_owned();
    temporary.push(".tmp");
    let temporary = PathBuf::from(temporary);
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    writeln!(options.open(&temporary)?, "{}", current.epoch)?;
    fs::rename(&temporary, path)?;
    Ok(true)
}

/// A positive decimal epoch of at most 19 digits, as every Probe SDK writes it.
fn parse(content: &[u8]) -> Option<u64> {
    let text = std::str::from_utf8(content).ok()?.trim();
    let digits = text.bytes().all(|byte| byte.is_ascii_digit());
    if !digits || text.len() > 19 || text.starts_with('0') {
        return None;
    }
    text.parse().ok()
}
