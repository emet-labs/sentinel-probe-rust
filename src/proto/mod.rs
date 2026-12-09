//! Prost messages for the Sentinel wire model, the Probe protocol and the OTLP trace and log
//! exports. Copied from the repository's committed `gen/rust/` tree by
//! `tools/stage-rust-sdk.sh`; never edit by hand.
#![allow(missing_docs, clippy::all, clippy::pedantic, dead_code)]

/// Canonical model messages.
pub mod model {
    /// Version 1.
    pub mod v1 {
        include!("sentinel.model.v1.rs");
    }
}

/// Probe protocol messages.
pub mod probe {
    /// Version 1.
    pub mod v1 {
        include!("sentinel.probe.v1.rs");
    }
}

pub mod otlp_logs;
pub mod otlp_trace;
