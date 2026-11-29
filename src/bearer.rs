//! The `Authorization: Bearer` value a Probe presents to Sentinel (#457, #705).
//!
//! Absent, no header is sent: a loopback Sentinel without `SENTINEL_API_TOKENS_FILE`
//! accepts unauthenticated exports.

use crate::error::Refusal;

/// RFC 6750 `b64token`: `1*( ALPHA / DIGIT / "-" / "." / "_" / "~" / "+" / "/" ) *"="`,
/// the same check Sentinel applies.
fn is_b64token(token: &str) -> bool {
    let body = token.trim_end_matches('=');
    !body.is_empty()
        && body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._~+/".contains(&b))
}

/// The `Authorization` value for `token`, trimmed. A blank or non-`b64token` value is a
/// [`Refusal`] whose detail never carries the token.
pub(crate) fn authorization(token: &str) -> Result<String, Refusal> {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return Err(Refusal::new(
            "invalid-bearer-token",
            "bearer token must not be blank",
        ));
    }
    if !is_b64token(trimmed) {
        return Err(Refusal::new(
            "invalid-bearer-token",
            "bearer token must be an RFC 6750 b64token",
        ));
    }
    Ok(format!("Bearer {trimmed}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_the_shared_table_without_echoing_the_token() {
        for token in ["", "  ", "two words", "a=b", "===", "tok\r\nx-evil: 1"] {
            let refusal = authorization(token).unwrap_err();
            assert_eq!(refusal.code, "invalid-bearer-token", "{token:?}");
            let shown = refusal.to_string();
            assert!(
                token.trim().is_empty() || !shown.contains(token.trim()),
                "{shown}"
            );
        }
    }

    #[test]
    fn accepts_and_trims_b64tokens() {
        assert_eq!(
            authorization(" probe-token ").unwrap(),
            "Bearer probe-token"
        );
        assert_eq!(
            authorization("a-b.c_d~e+f/g==").unwrap(),
            "Bearer a-b.c_d~e+f/g=="
        );
    }
}
