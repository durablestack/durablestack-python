# Changelog

## Unreleased

### Fixed

- A run reclaimed after its lease expired could keep executing on the old attempt with the same lease
  ownership, so two attempts both passed the lease checks and both ran their side effects. Ownership
  was tracked only by `worker_name` (by default the same value on every node), renewal failures were
  only logged, and losing the lease did not stop the running handler.

### Added

- Every claim (first run, retry, or reclaim) issues a new `lease_token` and a `fencing_token` that
  increases on every claim. Both are on `JobRun` and on `JobContext`; `JobRun.reclaimed` marks a claim
  that took over an expired lease.
- `extend_lease`, `mark_succeeded`, and `mark_failed` accept an optional `lease_token` and reject a
  write from any other attempt. The runtime always passes it.
- `JobContext.cancellation` (`LeaseCancellation`) and `LeaseLostError`. On lease loss async handlers
  are cancelled, the cancellation signal is set for sync handlers, and `stop_event` is set for
  three-argument handlers.
- Local lease deadline on the monotonic clock, enforced on a timer thread so a hung renewal call
  cannot delay it.
- Renewal retries with jittered exponential backoff and a per-call timeout.
- `DurableStackOptions.lease_renewal_interval` (default `lease_duration / 3`),
  `lease_renewal_timeout` (default interval / 2), and `lease_safety_margin` (default
  `lease_duration / 4`), validated at startup.
- `WARNING`/`ERROR` logs for renewal failures and stalls, lease loss, local-deadline cancellation,
  discarded results, and reclaims of expired leases.
- Schema version 2 for every provider: `lease_token` and `fencing_token` columns on the runs table,
  added idempotently by the existing schema bootstrap.

### Changed

- Default lease renewal interval is `lease_duration / 3` (was `lease_duration / 2`).
- PostgreSQL provider requires PostgreSQL 13 or later (`gen_random_uuid()`).
