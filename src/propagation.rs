//! Parent Event id propagation between services.
//!
//! The id travels in `x-sentinel-parent-event-id` on HTTP and message headers. `tracestate`
//! carries `sentinel=<eventId>` as an extract-time fallback for hops that only forward W3C
//! headers.

use std::collections::{BTreeMap, HashMap};

use opentelemetry::Context;

/// The parent Event id header.
pub const PARENT_EVENT_ID_HEADER: &str = "x-sentinel-parent-event-id";

/// A header bag: a map, a list of pairs, or (with the `http` feature) a `HeaderMap`.
pub trait Carrier {
    /// The value of header `name` (matched case-insensitively), several values joined by `,`.
    fn get(&self, name: &str) -> Option<String>;
    /// Sets header `name`, replacing every earlier value of any case.
    fn set(&mut self, name: &str, value: String);
}

#[allow(clippy::implicit_hasher)] // a header bag is always the default hasher
impl Carrier for HashMap<String, String> {
    fn get(&self, name: &str) -> Option<String> {
        self.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }
    fn set(&mut self, name: &str, value: String) {
        self.retain(|k, _| !k.eq_ignore_ascii_case(name));
        self.insert(name.to_owned(), value);
    }
}

impl Carrier for BTreeMap<String, String> {
    fn get(&self, name: &str) -> Option<String> {
        self.iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.clone())
    }
    fn set(&mut self, name: &str, value: String) {
        self.retain(|k, _| !k.eq_ignore_ascii_case(name));
        self.insert(name.to_owned(), value);
    }
}

impl Carrier for Vec<(String, String)> {
    fn get(&self, name: &str) -> Option<String> {
        let values: Vec<&str> = self
            .iter()
            .filter(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
            .collect();
        (!values.is_empty()).then(|| values.join(","))
    }
    fn set(&mut self, name: &str, value: String) {
        self.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
        self.push((name.to_owned(), value));
    }
}

#[cfg(feature = "http")]
impl Carrier for http::HeaderMap {
    fn get(&self, name: &str) -> Option<String> {
        let values: Vec<&str> = self
            .get_all(name)
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect();
        (!values.is_empty()).then(|| values.join(","))
    }
    fn set(&mut self, name: &str, value: String) {
        if let (Ok(name), Ok(value)) = (
            http::HeaderName::from_bytes(name.as_bytes()),
            http::HeaderValue::from_str(&value),
        ) {
            self.insert(name, value);
        }
    }
}

/// Writes the parent Event id header. A blank id is ignored.
pub fn inject_parent_event_id<C: Carrier + ?Sized>(carrier: &mut C, event_id: &str) {
    let id = event_id.trim();
    if !id.is_empty() {
        carrier.set(PARENT_EVENT_ID_HEADER, id.to_owned());
    }
}

/// The parent Event id: the header, else the `sentinel` entry of `tracestate`. `None` when
/// neither is present and non-blank.
#[must_use]
pub fn extract_parent_event_id<C: Carrier + ?Sized>(carrier: &C) -> Option<String> {
    if let Some(header) = carrier.get(PARENT_EVENT_ID_HEADER) {
        // A repeated header joins with commas; the first value wins.
        let first = header.split(',').next().unwrap_or_default().trim();
        if !first.is_empty() {
            return Some(first.to_owned());
        }
    }
    let state = carrier.get("tracestate")?;
    state.split(',').find_map(|member| {
        let (key, value) = member.split_once('=')?;
        let value = value.trim();
        (key.trim() == "sentinel" && !value.is_empty()).then(|| value.to_owned())
    })
}

/// A parent Event id carried in an OpenTelemetry [`Context`], so the stamping span processor
/// can use the id a remote caller sent as `sentinel.parent.event.id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParentEventId(pub String);

impl ParentEventId {
    /// A context derived from `cx` that carries `id`.
    #[must_use]
    pub fn attach(cx: &Context, id: impl Into<String>) -> Context {
        cx.with_value(Self(id.into()))
    }

    /// The id carried by `cx`, if any.
    #[must_use]
    pub fn current(cx: &Context) -> Option<String> {
        cx.get::<Self>().map(|p| p.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_round_trips_and_is_case_insensitive() {
        let mut headers: HashMap<String, String> = HashMap::new();
        headers.insert("X-Sentinel-Parent-Event-Id".into(), "old".into());
        inject_parent_event_id(&mut headers, "  evt-1 ");
        assert_eq!(headers.len(), 1);
        assert_eq!(extract_parent_event_id(&headers).as_deref(), Some("evt-1"));
        inject_parent_event_id(&mut headers, "   ");
        assert_eq!(extract_parent_event_id(&headers).as_deref(), Some("evt-1"));
    }

    #[test]
    fn tracestate_is_the_fallback() {
        let mut headers: Vec<(String, String)> =
            vec![("TraceState".into(), "vendor=a, sentinel=evt-2 ,b=c".into())];
        assert_eq!(extract_parent_event_id(&headers).as_deref(), Some("evt-2"));
        headers.push(("x-sentinel-parent-event-id".into(), "evt-3".into()));
        assert_eq!(extract_parent_event_id(&headers).as_deref(), Some("evt-3"));
        let blank: Vec<(String, String)> = vec![("tracestate".into(), "sentinel= ,x=y".into())];
        assert_eq!(extract_parent_event_id(&blank), None);
        assert_eq!(
            extract_parent_event_id(&Vec::<(String, String)>::new()),
            None
        );
    }

    #[test]
    fn a_context_carries_the_remote_parent() {
        let cx = ParentEventId::attach(&Context::new(), "evt-9");
        assert_eq!(ParentEventId::current(&cx).as_deref(), Some("evt-9"));
        assert_eq!(ParentEventId::current(&Context::new()), None);
    }
}
