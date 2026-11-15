//! Relevance projection of Events against an Event Filter (ADR-0006).
//!
//! This is projection, not sampling: it never drops a relevant Event, never drops an
//! attribute any selecting Specification could need, and never invents data. Where the answer
//! is uncertain it over-approximates upward.

use std::collections::HashSet;

use crate::model::{EventFilter, ProducerEvent, SpecificationFilter};

/// Whether a `SpecificationFilter` selects `event`. An absent `event_match`, or one with no
/// `event_kinds`, selects defensively; otherwise the kind must be listed exactly.
#[must_use]
pub fn selects(spec: &SpecificationFilter, event: &ProducerEvent) -> bool {
    match &spec.event_match {
        None => true,
        Some(m) => m.event_kinds.is_empty() || m.event_kinds.contains(&event.kind),
    }
}

/// Projects `event` against `filter`: a possibly attribute-trimmed copy when at least one
/// Specification selects it, `None` when none does (the Event is irrelevant to every
/// Specification and can be dropped). `causal_predecessor_ids` is never trimmed.
///
/// If any selecting Specification has no projected attribute keys, every attribute is kept.
#[must_use]
pub fn apply_filter(event: &ProducerEvent, filter: &EventFilter) -> Option<ProducerEvent> {
    let selecting: Vec<&SpecificationFilter> = filter
        .specifications
        .iter()
        .filter(|s| selects(s, event))
        .collect();
    if selecting.is_empty() {
        return None;
    }
    let project_all = selecting.iter().any(|s| {
        s.event_match
            .as_ref()
            .is_none_or(|m| m.projected_attribute_keys.is_empty())
    });
    let mut projected = event.clone();
    if !project_all {
        let keys: HashSet<&str> = selecting
            .iter()
            .filter_map(|s| s.event_match.as_ref())
            .flat_map(|m| m.projected_attribute_keys.iter().map(String::as_str))
            .collect();
        projected
            .attributes
            .retain(|entry| keys.contains(entry.key.as_str()));
    }
    Some(projected)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{AttributeEntry, EventMatch};

    fn spec(kinds: &[&str], keys: &[&str]) -> SpecificationFilter {
        SpecificationFilter {
            event_match: Some(EventMatch {
                event_kinds: kinds.iter().map(|s| (*s).to_owned()).collect(),
                projected_attribute_keys: keys.iter().map(|s| (*s).to_owned()).collect(),
                ..EventMatch::default()
            }),
            ..SpecificationFilter::default()
        }
    }

    fn event(kind: &str) -> ProducerEvent {
        ProducerEvent {
            kind: kind.to_owned(),
            attributes: ["a", "b", "c"]
                .iter()
                .map(|k| AttributeEntry {
                    key: (*k).to_owned(),
                    ..AttributeEntry::default()
                })
                .collect(),
            causal_predecessor_ids: vec!["p".to_owned()],
            ..ProducerEvent::default()
        }
    }

    #[test]
    fn selection_is_exact_and_defensive() {
        assert!(selects(&SpecificationFilter::default(), &event("x")));
        assert!(selects(&spec(&[], &[]), &event("x")));
        assert!(selects(&spec(&["a", "b"], &[]), &event("b")));
        assert!(!selects(&spec(&["order"], &[]), &event("order.charged")));
        assert!(selects(&spec(&[""], &[]), &event("")));
        assert!(!selects(&spec(&["a"], &[]), &event("")));
    }

    #[test]
    fn projection_unions_keys_and_keeps_everything_when_any_spec_is_empty() {
        let only_a = EventFilter {
            specifications: vec![spec(&["k"], &["a"])],
            ..EventFilter::default()
        };
        let kept = apply_filter(&event("k"), &only_a).unwrap();
        assert_eq!(kept.attributes.len(), 1);
        assert_eq!(kept.causal_predecessor_ids, vec!["p".to_owned()]);

        let union = EventFilter {
            specifications: vec![spec(&["k"], &["a"]), spec(&["k"], &["c"])],
            ..EventFilter::default()
        };
        assert_eq!(
            apply_filter(&event("k"), &union).unwrap().attributes.len(),
            2
        );

        let all = EventFilter {
            specifications: vec![spec(&["k"], &["a"]), spec(&["k"], &[])],
            ..EventFilter::default()
        };
        assert_eq!(apply_filter(&event("k"), &all).unwrap().attributes.len(), 3);

        assert!(apply_filter(&event("other"), &only_a).is_none());
        assert!(apply_filter(&event("k"), &EventFilter::default()).is_none());
    }
}
