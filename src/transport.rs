//! OTLP/HTTP transport: one blocking POST of a protobuf body.

use std::fmt;
use std::time::Duration;

use crate::error::Refusal;
use crate::keys::{PROTOBUF_MEDIA_TYPE, SOURCE_HANDLE_HEADER};
use crate::policy::parse_retry_after;

/// The answer to one POST.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TransportResponse {
    /// HTTP status.
    pub status: u16,
    /// `Retry-After`, already resolved to a wait, when the server sent one.
    pub retry_after: Option<Duration>,
    /// Response body (an `ExportTraceServiceResponse` on a 2xx).
    pub body: Vec<u8>,
}

/// Posts an OTLP protobuf body to a Sentinel path such as `/v1/traces` or `/v1/logs`.
///
/// `Err` means a transport error: no HTTP response (refused, reset, DNS, timeout). Tests
/// inject their own implementation; production uses [`HttpTransport`].
pub trait Transport: Send + Sync {
    /// Sends `body` to `path` on Sentinel with the `x-sentinel-source-handle` header.
    fn post(
        &self,
        path: &str,
        source_handle: &str,
        body: &[u8],
    ) -> Result<TransportResponse, String>;
}

/// The default [`Transport`]: a blocking `ureq` agent with a per-request timeout.
#[derive(Clone)]
pub struct HttpTransport {
    base: String,
    agent: ureq::Agent,
    /// `Bearer <token>`; deliberately absent from `Debug`.
    authorization: Option<String>,
}

impl fmt::Debug for HttpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpTransport")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

/// Validates `endpoint` (an `http` or `https` base URL) and joins `path`.
pub(crate) fn endpoint_url(endpoint: &str, path: &str) -> Result<String, Refusal> {
    let trimmed = endpoint.trim().trim_end_matches('/');
    let rest = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .ok_or_else(|| Refusal::new("invalid-endpoint", "an http or https URL is required"))?;
    if rest.is_empty() || rest.contains(char::is_whitespace) {
        return Err(Refusal::new(
            "invalid-endpoint",
            "an http or https URL is required",
        ));
    }
    Ok(format!("{trimmed}{path}"))
}

impl HttpTransport {
    /// A transport for the Sentinel base URL `endpoint`, for example `http://sentinel-live:8080`.
    pub fn new(endpoint: &str, timeout: Duration) -> Result<Self, Refusal> {
        let base = endpoint_url(endpoint, "")?;
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .timeout_global(Some(timeout))
            .build();
        Ok(Self {
            base,
            agent: config.into(),
            authorization: None,
        })
    }

    /// Presents `token` as `Authorization: Bearer` on every POST: the client credential
    /// Sentinel requires when its operator configured API authentication
    /// (`SENTINEL_API_TOKENS_FILE`, #457). Leave it unset for a loopback Sentinel without a
    /// token file.
    ///
    /// # Errors
    ///
    /// A [`Refusal`] `invalid-bearer-token` when `token` is blank or not an RFC 6750
    /// `b64token`. Neither the refusal nor this transport's `Debug` shows the token.
    pub fn with_bearer_token(mut self, token: &str) -> Result<Self, Refusal> {
        self.authorization = Some(crate::bearer::authorization(token)?);
        Ok(self)
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl Transport for HttpTransport {
    fn post(
        &self,
        path: &str,
        source_handle: &str,
        body: &[u8],
    ) -> Result<TransportResponse, String> {
        let url = format!("{}{path}", self.base);
        let mut request = self
            .agent
            .post(&url)
            .header("content-type", PROTOBUF_MEDIA_TYPE)
            .header(SOURCE_HANDLE_HEADER, source_handle);
        if let Some(authorization) = &self.authorization {
            request = request.header("authorization", authorization);
        }
        let mut response = request.send(body).map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| parse_retry_after(v, unix_now()));
        let body = response
            .body_mut()
            .read_to_vec()
            .map_err(|e| e.to_string())?;
        Ok(TransportResponse {
            status,
            retry_after,
            body,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_never_shows_the_bearer_token() {
        let transport = HttpTransport::new("http://127.0.0.1:1", Duration::from_secs(1))
            .unwrap()
            .with_bearer_token("probe-token")
            .unwrap();
        assert!(!format!("{transport:?}").contains("probe-token"));
    }

    #[test]
    fn endpoint_must_be_http_or_https() {
        assert_eq!(
            endpoint_url("http://127.0.0.1:8080/", "/v1/logs").unwrap(),
            "http://127.0.0.1:8080/v1/logs"
        );
        for bad in ["", "ftp://x", "127.0.0.1:8080", "http://", "http://a b"] {
            assert_eq!(
                endpoint_url(bad, "/v1/logs").unwrap_err().code,
                "invalid-endpoint",
                "{bad}"
            );
        }
    }
}
