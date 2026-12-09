// @generated
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DecideRequest {
    #[prost(string, tag="1")]
    pub request_id: ::prost::alloc::string::String,
    #[prost(string, tag="2")]
    pub idempotency_key: ::prost::alloc::string::String,
    #[prost(string, tag="3")]
    pub source_handle: ::prost::alloc::string::String,
    #[prost(uint64, optional, tag="4")]
    pub filter_epoch: ::core::option::Option<u64>,
    #[prost(message, optional, tag="5")]
    pub producer_event: ::core::option::Option<super::super::model::v1::ProducerEvent>,
    /// Relative budget remaining at this hop. Each hop decrements it using a local
    /// monotonic clock; it is never an absolute deadline from another clock domain.
    #[prost(uint64, optional, tag="6")]
    pub remaining_transport_budget_nanoseconds: ::core::option::Option<u64>,
}
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SpecificationDecision {
    #[prost(string, tag="1")]
    pub specification_id: ::prost::alloc::string::String,
    #[prost(string, tag="2")]
    pub specification_version: ::prost::alloc::string::String,
    #[prost(enumeration="DecisionAction", tag="3")]
    pub action: i32,
    #[prost(enumeration="super::super::model::v1::FailMode", tag="4")]
    pub fail_mode: i32,
    #[prost(enumeration="UnresolvedReason", optional, tag="5")]
    pub unresolved_reason: ::core::option::Option<i32>,
}
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct DecideResponse {
    #[prost(string, tag="1")]
    pub request_id: ::prost::alloc::string::String,
    #[prost(enumeration="DecisionAction", tag="2")]
    pub action: i32,
    #[prost(message, repeated, tag="3")]
    pub specifications: ::prost::alloc::vec::Vec<SpecificationDecision>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum DecisionAction {
    Unspecified = 0,
    Permit = 1,
    Deny = 2,
    Defer = 3,
}
impl DecisionAction {
    /// String value of the enum field names used in the ProtoBuf definition.
    ///
    /// The values are not transformed in any way and thus are considered stable
    /// (if the ProtoBuf definition does not change) and safe for programmatic use.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            DecisionAction::Unspecified => "DECISION_ACTION_UNSPECIFIED",
            DecisionAction::Permit => "DECISION_ACTION_PERMIT",
            DecisionAction::Deny => "DECISION_ACTION_DENY",
            DecisionAction::Defer => "DECISION_ACTION_DEFER",
        }
    }
    /// Creates an enum from field names used in the ProtoBuf definition.
    pub fn from_str_name(value: &str) -> ::core::option::Option<Self> {
        match value {
            "DECISION_ACTION_UNSPECIFIED" => Some(Self::Unspecified),
            "DECISION_ACTION_PERMIT" => Some(Self::Permit),
            "DECISION_ACTION_DENY" => Some(Self::Deny),
            "DECISION_ACTION_DEFER" => Some(Self::Defer),
            _ => None,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum UnresolvedReason {
    Unspecified = 0,
    PrefixUncertainty = 1,
    ObservationalUncertainty = 2,
    EpistemicUncertainty = 3,
    EvidenceGap = 4,
    Timeout = 5,
}
impl UnresolvedReason {
    /// String value of the enum field names used in the ProtoBuf definition.
    ///
    /// The values are not transformed in any way and thus are considered stable
    /// (if the ProtoBuf definition does not change) and safe for programmatic use.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            UnresolvedReason::Unspecified => "UNRESOLVED_REASON_UNSPECIFIED",
            UnresolvedReason::PrefixUncertainty => "UNRESOLVED_REASON_PREFIX_UNCERTAINTY",
            UnresolvedReason::ObservationalUncertainty => "UNRESOLVED_REASON_OBSERVATIONAL_UNCERTAINTY",
            UnresolvedReason::EpistemicUncertainty => "UNRESOLVED_REASON_EPISTEMIC_UNCERTAINTY",
            UnresolvedReason::EvidenceGap => "UNRESOLVED_REASON_EVIDENCE_GAP",
            UnresolvedReason::Timeout => "UNRESOLVED_REASON_TIMEOUT",
        }
    }
    /// Creates an enum from field names used in the ProtoBuf definition.
    pub fn from_str_name(value: &str) -> ::core::option::Option<Self> {
        match value {
            "UNRESOLVED_REASON_UNSPECIFIED" => Some(Self::Unspecified),
            "UNRESOLVED_REASON_PREFIX_UNCERTAINTY" => Some(Self::PrefixUncertainty),
            "UNRESOLVED_REASON_OBSERVATIONAL_UNCERTAINTY" => Some(Self::ObservationalUncertainty),
            "UNRESOLVED_REASON_EPISTEMIC_UNCERTAINTY" => Some(Self::EpistemicUncertainty),
            "UNRESOLVED_REASON_EVIDENCE_GAP" => Some(Self::EvidenceGap),
            "UNRESOLVED_REASON_TIMEOUT" => Some(Self::Timeout),
            _ => None,
        }
    }
}
/// Probe to server.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ProbeMessage {
    #[prost(oneof="probe_message::Message", tags="1, 2, 3, 4, 5")]
    pub message: ::core::option::Option<probe_message::Message>,
}
/// Nested message and enum types in `ProbeMessage`.
pub mod probe_message {
    #[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum Message {
        /// Must be the first message of a session, and sent exactly once.
        #[prost(message, tag="1")]
        Hello(super::Hello),
        #[prost(message, tag="2")]
        EventBatch(super::EventBatch),
        #[prost(message, tag="3")]
        SourceStatus(super::SourceStatus),
        #[prost(message, tag="4")]
        Heartbeat(super::Heartbeat),
        #[prost(message, tag="5")]
        HaltAck(super::HaltAck),
    }
}
/// Server to Probe.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ServerMessage {
    #[prost(oneof="server_message::Message", tags="1, 2, 3, 4, 5, 6")]
    pub message: ::core::option::Option<server_message::Message>,
}
/// Nested message and enum types in `ServerMessage`.
pub mod server_message {
    #[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum Message {
        #[prost(message, tag="1")]
        Welcome(super::Welcome),
        #[prost(message, tag="2")]
        FilterPush(super::FilterPush),
        #[prost(message, tag="3")]
        BatchAck(super::BatchAck),
        #[prost(message, tag="4")]
        Halt(super::Halt),
        #[prost(message, tag="5")]
        Resume(super::Resume),
        #[prost(message, tag="6")]
        Nack(super::Nack),
    }
}
/// Opens a session. Everything here is a claim: the source handle is resolved in the source
/// registry, and the credential authenticates it.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Hello {
    /// The source handle, as in the x-sentinel-source-handle header of the HTTP wire.
    #[prost(string, tag="1")]
    pub source_handle: ::prost::alloc::string::String,
    /// The protocol versions this Probe speaks, newest first (for example "1"). The server
    /// picks one and names it in Welcome, or refuses with NACK_REASON_UNSUPPORTED_VERSION.
    #[prost(string, repeated, tag="2")]
    pub protocol_versions: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
    /// Capabilities this Probe says it supports. Advisory: effective capabilities are the
    /// deployment's (the source registry), and Welcome reports them.
    #[prost(enumeration="super::super::model::v1::SourceCapability", repeated, tag="3")]
    pub supported_capabilities: ::prost::alloc::vec::Vec<i32>,
    /// A fresh random value per session, echoed in Welcome. It binds a Welcome to this Hello.
    #[prost(bytes="vec", tag="4")]
    pub session_nonce: ::prost::alloc::vec::Vec<u8>,
    /// The per-source bearer credential (ADR-0040 section 7), used when the transport carries
    /// no `authorization` metadata. When both are present the transport metadata is used.
    /// It is never logged or echoed.
    #[prost(string, tag="5")]
    pub credential: ::prost::alloc::string::String,
    /// Compression the Probe can decode on server messages: "identity" or "gzip".
    #[prost(string, repeated, tag="6")]
    pub accepted_compression: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
}
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Welcome {
    /// The negotiated protocol version, one of Hello.protocol_versions.
    #[prost(string, tag="1")]
    pub protocol_version: ::prost::alloc::string::String,
    /// Echo of Hello.session_nonce.
    #[prost(bytes="vec", tag="2")]
    pub session_nonce: ::prost::alloc::vec::Vec<u8>,
    /// Sentinel-assigned identity for this session, for audit and correlation.
    #[prost(string, tag="3")]
    pub session_id: ::prost::alloc::string::String,
    /// The lease (ADR-0040 section 5). If the Probe loses contact for longer than this, it
    /// applies each matched Specification's fail mode as if every decision had timed out.
    /// A relative duration on the Probe's monotonic clock, never an absolute deadline.
    #[prost(uint64, tag="4")]
    pub lease_duration_nanoseconds: u64,
    /// The most Events the Probe may have in flight (sent, unacknowledged) at once.
    #[prost(uint32, tag="5")]
    pub initial_credits: u32,
    /// The source tier and capabilities Sentinel assigned (ADR-0024). Not negotiable.
    #[prost(enumeration="super::super::model::v1::SourceTier", tag="6")]
    pub effective_tier: i32,
    #[prost(enumeration="super::super::model::v1::SourceCapability", repeated, tag="7")]
    pub effective_capabilities: ::prost::alloc::vec::Vec<i32>,
}
/// Events with their DeliverySlot identity (ADR-0035), carried in each ProducerEvent.sequence.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct EventBatch {
    /// Chosen by the Probe, unique within the session, echoed in BatchAck. It is a correlation
    /// handle only; idempotency is by DeliverySlot, not by batch id.
    #[prost(uint64, tag="1")]
    pub batch_id: u64,
    #[prost(message, repeated, tag="2")]
    pub events: ::prost::alloc::vec::Vec<super::super::model::v1::ProducerEvent>,
}
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct EventResult {
    #[prost(message, optional, tag="1")]
    pub slot: ::core::option::Option<super::super::model::v1::SequenceCoordinate>,
    #[prost(enumeration="EventDisposition", tag="2")]
    pub disposition: i32,
    /// Human-readable detail for a refusal. Not a stable contract.
    #[prost(string, tag="3")]
    pub detail: ::prost::alloc::string::String,
}
/// The acknowledgement and refreshed flow-control credits for one EventBatch.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct BatchAck {
    #[prost(uint64, tag="1")]
    pub batch_id: u64,
    /// One result per Event of the batch, in batch order.
    #[prost(message, repeated, tag="2")]
    pub results: ::prost::alloc::vec::Vec<EventResult>,
    /// Per sequence epoch, the highest sequence among the slots this session has had
    /// acknowledged as held (ACCEPTED or DUPLICATE). It is not a contiguity claim and never
    /// decreases within a session: gaps are judged from the Probe's own SourceStatus
    /// (complete_through), not from this field.
    #[prost(message, repeated, tag="3")]
    pub high_water_marks: ::prost::alloc::vec::Vec<super::super::model::v1::SequenceCoordinate>,
    /// The in-flight Event allowance after this acknowledgement (absolute, not a delta).
    #[prost(uint32, tag="4")]
    pub credits: u32,
}
/// The Probe's source status: sequence bounds, completeness, liveness and the actual
/// acknowledged Filter epoch, all carried by the model's completeness signal.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct SourceStatus {
    #[prost(message, optional, tag="1")]
    pub signal: ::core::option::Option<super::super::model::v1::ProducerCompletenessSignal>,
}
/// Keeps the lease alive when the Probe has nothing else to send. It carries no evidence.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Heartbeat {
    /// The Probe's own clock reading, for audit. Never an authority for Observation Time.
    #[prost(message, optional, tag="1")]
    pub sent_at: ::core::option::Option<super::super::model::v1::OccurrenceTime>,
}
/// A versioned Event Filter and its epoch (ADR-0006). The epoch is in the Filter. The Probe
/// acknowledges it by reporting the epoch in SourceStatus, not here: acknowledged means the
/// Probe is actually applying it.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct FilterPush {
    #[prost(message, optional, tag="1")]
    pub filter: ::core::option::Option<super::super::model::v1::EventFilter>,
}
/// The scope of an operator halt. A Probe that does not recognise a kind (the enum is open)
/// acknowledges it and treats it as source-wide, the safe reading (ADR-0040 section 5).
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct HaltScope {
    #[prost(enumeration="HaltScopeKind", tag="1")]
    pub kind: i32,
    /// Set when kind is SPECIFICATION.
    #[prost(string, tag="2")]
    pub specification_id: ::prost::alloc::string::String,
}
/// An operator halt (ADR-0040 section 5.2). While in force the SDK's enforcement gate denies
/// ask-and-block Events in scope; ship-async evidence keeps flowing. A halt never rewrites
/// a Verdict and never turns a detect-only Specification into an enforced one.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Halt {
    #[prost(string, tag="1")]
    pub halt_id: ::prost::alloc::string::String,
    #[prost(message, optional, tag="2")]
    pub scope: ::core::option::Option<HaltScope>,
    #[prost(string, tag="3")]
    pub reason: ::prost::alloc::string::String,
    /// Relative duration, measured by the Probe on its own monotonic clock from the moment it
    /// receives the Halt. Never an absolute deadline.
    #[prost(uint64, tag="4")]
    pub duration_nanoseconds: u64,
}
/// Ends a halt early.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Resume {
    #[prost(string, tag="1")]
    pub halt_id: ::prost::alloc::string::String,
}
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct HaltAck {
    #[prost(string, tag="1")]
    pub halt_id: ::prost::alloc::string::String,
    #[prost(enumeration="HaltAckState", tag="2")]
    pub state: i32,
    /// The scope the Probe applied. An unrecognised scope is reported as SOURCE.
    #[prost(message, optional, tag="3")]
    pub applied_scope: ::core::option::Option<HaltScope>,
    /// What remains of the duration on the Probe's monotonic clock, when IN_FORCE.
    #[prost(uint64, tag="4")]
    pub remaining_duration_nanoseconds: u64,
}
/// A refusal of a message or of the session. For a session-level reason the server closes
/// the stream after sending it. A refused request stores nothing.
#[allow(clippy::derive_partial_eq_without_eq)]
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Nack {
    #[prost(enumeration="NackReason", tag="1")]
    pub reason: i32,
    /// Set when the Nack answers a specific EventBatch.
    #[prost(uint64, optional, tag="2")]
    pub batch_id: ::core::option::Option<u64>,
    /// Human-readable detail. Not a stable contract.
    #[prost(string, tag="3")]
    pub detail: ::prost::alloc::string::String,
}
/// Why one Event of a batch was or was not stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum EventDisposition {
    Unspecified = 0,
    /// Stored.
    Accepted = 1,
    /// The DeliverySlot was already stored with identical content; dropped idempotently.
    /// Either of ACCEPTED and DUPLICATE means Sentinel durably holds the Event. In a batch that
    /// also redelivers Events the server may report a newly stored Event as DUPLICATE: a Probe
    /// may rely on "held", not on which delivery stored it.
    Duplicate = 2,
    /// The DeliverySlot was already stored with different content (ADR-0035). Not stored.
    RefusedConflict = 3,
    /// The Event lies above a closed completeness boundary (ADR-0035). Not stored.
    RefusedAboveBoundary = 4,
    /// The Event is outside the source's contract: undeclared capability, or it fails
    /// validation. Not stored.
    RefusedOutOfContract = 5,
    /// Sentinel could not store it now (for example the store is unavailable). The Probe may
    /// resend the same slot.
    RetryLater = 6,
}
impl EventDisposition {
    /// String value of the enum field names used in the ProtoBuf definition.
    ///
    /// The values are not transformed in any way and thus are considered stable
    /// (if the ProtoBuf definition does not change) and safe for programmatic use.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            EventDisposition::Unspecified => "EVENT_DISPOSITION_UNSPECIFIED",
            EventDisposition::Accepted => "EVENT_DISPOSITION_ACCEPTED",
            EventDisposition::Duplicate => "EVENT_DISPOSITION_DUPLICATE",
            EventDisposition::RefusedConflict => "EVENT_DISPOSITION_REFUSED_CONFLICT",
            EventDisposition::RefusedAboveBoundary => "EVENT_DISPOSITION_REFUSED_ABOVE_BOUNDARY",
            EventDisposition::RefusedOutOfContract => "EVENT_DISPOSITION_REFUSED_OUT_OF_CONTRACT",
            EventDisposition::RetryLater => "EVENT_DISPOSITION_RETRY_LATER",
        }
    }
    /// Creates an enum from field names used in the ProtoBuf definition.
    pub fn from_str_name(value: &str) -> ::core::option::Option<Self> {
        match value {
            "EVENT_DISPOSITION_UNSPECIFIED" => Some(Self::Unspecified),
            "EVENT_DISPOSITION_ACCEPTED" => Some(Self::Accepted),
            "EVENT_DISPOSITION_DUPLICATE" => Some(Self::Duplicate),
            "EVENT_DISPOSITION_REFUSED_CONFLICT" => Some(Self::RefusedConflict),
            "EVENT_DISPOSITION_REFUSED_ABOVE_BOUNDARY" => Some(Self::RefusedAboveBoundary),
            "EVENT_DISPOSITION_REFUSED_OUT_OF_CONTRACT" => Some(Self::RefusedOutOfContract),
            "EVENT_DISPOSITION_RETRY_LATER" => Some(Self::RetryLater),
            _ => None,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum HaltScopeKind {
    Unspecified = 0,
    Source = 1,
    Specification = 2,
    All = 3,
}
impl HaltScopeKind {
    /// String value of the enum field names used in the ProtoBuf definition.
    ///
    /// The values are not transformed in any way and thus are considered stable
    /// (if the ProtoBuf definition does not change) and safe for programmatic use.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            HaltScopeKind::Unspecified => "HALT_SCOPE_KIND_UNSPECIFIED",
            HaltScopeKind::Source => "HALT_SCOPE_KIND_SOURCE",
            HaltScopeKind::Specification => "HALT_SCOPE_KIND_SPECIFICATION",
            HaltScopeKind::All => "HALT_SCOPE_KIND_ALL",
        }
    }
    /// Creates an enum from field names used in the ProtoBuf definition.
    pub fn from_str_name(value: &str) -> ::core::option::Option<Self> {
        match value {
            "HALT_SCOPE_KIND_UNSPECIFIED" => Some(Self::Unspecified),
            "HALT_SCOPE_KIND_SOURCE" => Some(Self::Source),
            "HALT_SCOPE_KIND_SPECIFICATION" => Some(Self::Specification),
            "HALT_SCOPE_KIND_ALL" => Some(Self::All),
            _ => None,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum HaltAckState {
    Unspecified = 0,
    /// The Probe is holding ask-and-block actions in scope.
    InForce = 1,
    /// The Probe has no ask-and-block capability and cannot hold an action (cannot-halt).
    CannotHalt = 2,
    /// The halt ended (duration elapsed or Resume received).
    Ended = 3,
}
impl HaltAckState {
    /// String value of the enum field names used in the ProtoBuf definition.
    ///
    /// The values are not transformed in any way and thus are considered stable
    /// (if the ProtoBuf definition does not change) and safe for programmatic use.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            HaltAckState::Unspecified => "HALT_ACK_STATE_UNSPECIFIED",
            HaltAckState::InForce => "HALT_ACK_STATE_IN_FORCE",
            HaltAckState::CannotHalt => "HALT_ACK_STATE_CANNOT_HALT",
            HaltAckState::Ended => "HALT_ACK_STATE_ENDED",
        }
    }
    /// Creates an enum from field names used in the ProtoBuf definition.
    pub fn from_str_name(value: &str) -> ::core::option::Option<Self> {
        match value {
            "HALT_ACK_STATE_UNSPECIFIED" => Some(Self::Unspecified),
            "HALT_ACK_STATE_IN_FORCE" => Some(Self::InForce),
            "HALT_ACK_STATE_CANNOT_HALT" => Some(Self::CannotHalt),
            "HALT_ACK_STATE_ENDED" => Some(Self::Ended),
            _ => None,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, ::prost::Enumeration)]
#[repr(i32)]
pub enum NackReason {
    Unspecified = 0,
    /// No credential, or one that does not authenticate the source handle.
    Unauthenticated = 1,
    /// The source handle is not in the source registry.
    UnknownSource = 2,
    UnsupportedVersion = 3,
    /// A message out of order (no Hello first, a second Hello) or one that cannot be decoded.
    ProtocolViolation = 4,
    /// The Probe sent more in-flight Events than its credits allow.
    CreditsExceeded = 5,
    /// Sentinel cannot serve the session now. The Probe may reconnect with backoff.
    Unavailable = 6,
    /// A well-formed message that Sentinel refused under its admission rules, for example a
    /// SourceStatus that would regress or reopen a closed sequence epoch (ADR-0035). The detail
    /// names the rule. The session stays open, and the refused message stored nothing.
    Refused = 7,
}
impl NackReason {
    /// String value of the enum field names used in the ProtoBuf definition.
    ///
    /// The values are not transformed in any way and thus are considered stable
    /// (if the ProtoBuf definition does not change) and safe for programmatic use.
    pub fn as_str_name(&self) -> &'static str {
        match self {
            NackReason::Unspecified => "NACK_REASON_UNSPECIFIED",
            NackReason::Unauthenticated => "NACK_REASON_UNAUTHENTICATED",
            NackReason::UnknownSource => "NACK_REASON_UNKNOWN_SOURCE",
            NackReason::UnsupportedVersion => "NACK_REASON_UNSUPPORTED_VERSION",
            NackReason::ProtocolViolation => "NACK_REASON_PROTOCOL_VIOLATION",
            NackReason::CreditsExceeded => "NACK_REASON_CREDITS_EXCEEDED",
            NackReason::Unavailable => "NACK_REASON_UNAVAILABLE",
            NackReason::Refused => "NACK_REASON_REFUSED",
        }
    }
    /// Creates an enum from field names used in the ProtoBuf definition.
    pub fn from_str_name(value: &str) -> ::core::option::Option<Self> {
        match value {
            "NACK_REASON_UNSPECIFIED" => Some(Self::Unspecified),
            "NACK_REASON_UNAUTHENTICATED" => Some(Self::Unauthenticated),
            "NACK_REASON_UNKNOWN_SOURCE" => Some(Self::UnknownSource),
            "NACK_REASON_UNSUPPORTED_VERSION" => Some(Self::UnsupportedVersion),
            "NACK_REASON_PROTOCOL_VIOLATION" => Some(Self::ProtocolViolation),
            "NACK_REASON_CREDITS_EXCEEDED" => Some(Self::CreditsExceeded),
            "NACK_REASON_UNAVAILABLE" => Some(Self::Unavailable),
            "NACK_REASON_REFUSED" => Some(Self::Refused),
            _ => None,
        }
    }
}
// @@protoc_insertion_point(module)
