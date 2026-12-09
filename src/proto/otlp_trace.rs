//! Prost 0.12.6 messages for an uncompressed OTLP trace export.
//!
//! Generated from OpenTelemetry proto tag v1.5.0
//! (`opentelemetry/proto/collector/trace/v1/trace_service.proto` and the trace,
//! resource, and common messages it imports). Regenerate with prost-build
//! 0.12.6, the workspace prost pin, and commit the emitted `.rs` files beside
//! this module. Do not put those protos under `proto/sentinel/`.
//!
//! The crates.io `opentelemetry-proto` crate is not a dependency. The release
//! that still uses prost 0.12 exposes its messages only together with tonic,
//! and tonic links tokio, which `sentinel-ingest` must not link.

#![allow(dead_code, missing_docs, clippy::all, clippy::pedantic)]

pub mod opentelemetry {
    pub mod proto {
        pub mod collector {
            pub mod trace {
                pub mod v1 {
                    include!("opentelemetry.proto.collector.trace.v1.rs");
                }
            }
        }
        pub mod common {
            pub mod v1 {
                include!("opentelemetry.proto.common.v1.rs");
            }
        }
        pub mod resource {
            pub mod v1 {
                include!("opentelemetry.proto.resource.v1.rs");
            }
        }
        pub mod trace {
            pub mod v1 {
                include!("opentelemetry.proto.trace.v1.rs");
            }
        }
    }
}
