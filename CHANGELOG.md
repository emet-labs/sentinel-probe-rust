# Changelog

## Unreleased

### Breaking

- `decode_inbound_logs` refuses a `DecideResponse` whose aggregate action, or any
  per-Specification action, is unspecified or unknown (#489). The whole export is refused with
  the code `unspecified-action` or `unknown-action`, the receiver answers 400, and the
  `on_decision` callback is not called. Before, the action was decoded and handed to the
  callback, although it means nothing to an enforcing caller (ADR-0023). Sentinel's encoder
  never sends such an answer, and every other Probe SDK already refused it. A caller that
  relied on receiving one must stop.
