# Changelog

## Unreleased

### Fixed

- MySQL: read-only store methods (`get_run`, `get_recent_runs`, `get_runs_by_status`, `get_runs_by_job_name`, `get_enqueued_runs`, `get_due_recurring_jobs`, `get_recurring_jobs`, `get_runtime_command_receipts`) left the connection's transaction open. With autocommit off, the connection kept a REPEATABLE READ snapshot, so a reader such as a web process could keep seeing an old status after a worker committed a change. These methods now roll back after reading, which ends the snapshot.
- SQL Server, SQLite and in-memory: the claim path that fails a run which is out of attempts now clears `lease_token`, matching PostgreSQL and MySQL.
- Docs: the README now says that, after a local deadline, a handler that returns normally is recorded as succeeded.
- MySQL: every store operation failed with `TypeError: 'DictCursor' object does not support the asynchronous context manager protocol`, because pymysql cursors were used in `async with`. Each operation now takes the store lock with `async with self._lock:` and opens the cursor with a plain `with` block.
- MySQL: a guarded write that set the same values as the stored row (for example a lease renewal with the same expiry) reported 0 affected rows, so a renewal by the current lease holder looked like a lost lease. The MySQL connection now uses `CLIENT.FOUND_ROWS`, so affected-row counts report matched rows.
- MySQL: the claim path that fails a run which is out of attempts now clears `lease_token`, matching PostgreSQL.
- After the local lease deadline (`deadline_exceeded`), a handler that still returned normally now has its result recorded through the token-guarded completion write, if no other attempt has claimed the run. Before, the result was discarded and the run was re-run. If another attempt holds the lease, or the handler was cancelled, the result is still discarded. This matches the .NET and Node.js libraries.

## 2.0.0 - 2026-12-07

Lease fencing release. Versioned 2.0.0 for parity with the .NET and Node.js libraries, which ship the same fix.

### Fixed

- A run that was reclaimed after its lease expired could keep running on the older attempt. Both attempts passed every lease check and both ran their side effects.
  - Ownership was tracked only by `worker_name`, which by default is the same value on every node.
  - Renewal failures were only logged.
  - Losing the lease did not stop the running handler.

### Breaking changes

- `DurableJobStore` implementations must accept a `lease_token` keyword argument on `extend_lease`, `mark_succeeded` and `mark_failed`, and the runtime always passes it.
  - Only the current lease token may extend, complete or fail a run.
  - `claim_due_runs` must issue a new `lease_token` and increment `fencing_token` on every claim.
  - The built-in providers already do all of this.
- PostgreSQL 13 or later is required, because claims use `gen_random_uuid()`.
- The default lease renewal interval is now `lease_duration / 3` (it was `lease_duration / 2`).
- New lease settings are validated at startup. A configuration where `lease_renewal_interval + lease_renewal_timeout + lease_safety_margin` exceeds `lease_duration` raises `ValueError`.

### Added

- Every claim (first run, retry or reclaim) issues a new `lease_token` and a `fencing_token` that goes up by one each time.
  - Both are on `JobRun` and on `JobContext`, next to `run_id` and `attempt`.
  - `JobRun.reclaimed` marks a claim that took over an expired lease.
- `JobContext.cancellation` (`LeaseCancellation`) is set when the attempt loses its lease.
  - `reason` is `"lease_lost"` when a renewal found the lease gone, or `"deadline_exceeded"` when no renewal was confirmed before the local lease deadline.
  - `raise_if_cancelled()` raises `DurableStackLeaseLostError`.
  - Async handlers are cancelled, and three-argument handlers also see `stop_event` set.
- The local lease deadline (`last confirmed renewal + lease_duration - lease_safety_margin`) runs on the monotonic clock and is enforced on a timer thread, so a hung renewal call cannot delay it.
- Renewals retry with jittered exponential backoff and use a per-call timeout.
- New settings on `DurableStackOptions`:
  - `lease_renewal_interval`, default `lease_duration / 3`
  - `lease_renewal_timeout`, default interval / 2
  - `lease_safety_margin`, default `max(interval, lease_duration / 4)`
- New log messages on the `durablestack.core.processor` logger:
  - WARNING: renewal failures and stalls, reclaims of expired leases, discarded results
  - ERROR: lease loss and local-deadline cancellation
- Schema version 2 for every provider adds `lease_token` and `fencing_token` columns to the runs table. The existing schema bootstrap applies it at startup, and existing rows get a fencing token of 0.

### Upgrade

1. **Stop all 1.x workers before upgrading. Rolling upgrades are not supported.** A 1.x worker does not issue a new lease token when it claims a run, and its writes check only the worker name, so a 1.x worker running against the same tables alongside 2.x workers can still overwrite a 2.x lease. The schema change itself is additive.
2. Use `context.fencing_token`, or `context.run_id` plus `context.attempt`, to make external writes idempotent. Store the fencing token with each write and reject a write whose token is lower than one already recorded.
3. Sync handlers can't be interrupted. Check `context.cancellation.is_cancelled`, or call `context.cancellation.raise_if_cancelled()`, between units of work.
4. Make sure your logging configuration captures the `durablestack.core.processor` logger at WARNING or above.
5. Set a distinct `worker_name` per process so log lines identify the worker. Fencing no longer depends on it.

## 1.3.0 - 2026-11-28

### Packaging

- Added Documentation and Comparisons project URLs, and README badges and links to the site and docs.


## 1.2.0 - 2026-11-17

First stable release of the DurableStack Python runtime, versioned 1.2.0 to keep major.minor parity with the .NET and Node.js libraries.

### Fixed

- PostgreSQL migrations failed for some table prefixes, including the default `durable_stack`, because the advisory lock key could exceed PostgreSQL's signed `bigint` range.
- PostgreSQL job leases shorter than one second were rounded up to one second, so lease expiry did not match the other providers or the provider contract tests.

### Packaging

- Declared Production/Stable on PyPI.
- Added an MIT `LICENSE` file.
- Corrected GitHub repository URLs to the `durablestackhq` organization.
