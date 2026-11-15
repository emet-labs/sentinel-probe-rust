use std::fmt;

/// A contract refusal: the span, log or payload does not satisfy the Probe wire contract
/// (#398), so nothing is encoded or accepted. `code` is a stable kebab-case token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// Stable machine-readable code, for example `missing-event-id`.
    pub code: &'static str,
    /// Human-readable detail; never a secret.
    pub detail: String,
}

impl Refusal {
    pub(crate) fn new(code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            code,
            detail: detail.into(),
        }
    }
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.detail.is_empty() {
            write!(f, "otlp: refused: {}", self.code)
        } else {
            write!(f, "otlp: refused: {}: {}", self.code, self.detail)
        }
    }
}

impl std::error::Error for Refusal {}
