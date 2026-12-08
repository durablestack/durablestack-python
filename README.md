# DurableStack for Python

![DurableStack Logo](https://docs.durablestack.com/images/branding/logo-light-28.png)

DurableStack provides reliable background jobs and recurring scheduling for Python applications.

[![PyPI](https://img.shields.io/pypi/v/durablestack)](https://pypi.org/project/durablestack/)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[Website](https://durablestack.com) · [Documentation](https://docs.durablestack.com/docs/v1/python) · [Quick start](https://docs.durablestack.com/docs/v1/start-here/quick-start) · [Compare](https://durablestack.com/alternatives)

## Install

```bash
pip install durablestack
```

## Quick Start

```python
from datetime import datetime, UTC

from durablestack import create_durable_stack


async def send_email(payload: object) -> None:
    print("sending", payload)


async def cleanup_cache(payload: object) -> None:
    print("cleanup", payload)


runtime = create_durable_stack()
runtime.register_job("send-email", send_email)
runtime.register_recurring("cleanup-cache", "*/5 * * * *", "UTC", cleanup_cache)

await runtime.start()
run_id = await runtime.enqueue("send-email", {"to": "hello@example.com"})
print("enqueued", run_id)

recurring_run_id = await runtime.run_scheduled_job_now("cleanup-cache")
print("recurring run", recurring_run_id)

await runtime.stop()
```

## Providers

- InMemory
- PostgreSQL
- MySQL
- SQL Server
- SQLite

## Runtime Features

- Durable lifecycle with lease-based execution and per-claim fencing tokens
- Lease loss cancels the running attempt (renewal mismatch or local lease deadline)
- Retries with configurable backoff behavior
- Recurring schedules with IANA time zones
- Runtime-control command sync and receipt tracking
- Hosted telemetry ingestion support

## Lease Fencing and Lease Loss

Every worker polls the store and competes for due runs on each tick; a run is executed by whichever
worker holds its lease. Each claim, including a retry or a reclaim of an expired lease, issues a new
`lease_token` and a `fencing_token` one higher than the run's previous value. Renewals and completion
writes are accepted only for the current `lease_token`, so an older attempt can never extend, complete,
or fail a run that has been reclaimed.

Handlers that take a context receive these values on `JobContext`:

| Field | Meaning |
| --- | --- |
| `run_id` | The run being executed. |
| `attempt` | Attempt number for this run (1-based). |
| `lease_token` | Random token for this attempt's lease. Changes on every claim. |
| `fencing_token` | Integer that increases on every claim. Later attempts always have a higher value. |
| `cancellation` | `LeaseCancellation` signal, set when this attempt loses its lease. `reason` is `"lease_lost"` or `"deadline_exceeded"`. |

Use the fencing token to make external side effects idempotent: store it with each write and reject
writes that carry a lower value than one already recorded for the same item.

```python
from durablestack.core.models import JobContext


async def migrate_ticket(payload: dict[str, str], context: JobContext) -> None:
    key = f"{context.run_id}:{payload['ticket_id']}"
    # Insert only if no write exists for this key with a fencing token >= ours.
    await save_once(key, fencing_token=context.fencing_token)
```

When an attempt loses its lease it is stopped:

- A renewal that finds the lease held by another attempt (or the run no longer leased) cancels the
  attempt immediately.
- A local deadline on the monotonic clock cancels the attempt if no renewal has been confirmed by
  `last confirmed renewal + lease_duration - lease_safety_margin`, before another worker could reclaim
  it. The deadline runs on its own timer thread, so it still fires if a renewal call hangs.
- Async handlers are cancelled with `asyncio.CancelledError`. Sync handlers run in a worker thread and
  cannot be interrupted; they should check `context.cancellation.is_cancelled`, call
  `context.cancellation.raise_if_cancelled()` (raises `DurableStackLeaseLostError`), or wait on
  `context.cancellation.wait(timeout)` between units of work.
- Three-argument handlers `(payload, context, stop_event)` also see `stop_event` set on lease loss.
- The result of an attempt that lost its lease is discarded and logged, with one exception: after a
  local deadline (`deadline_exceeded`), a handler that returns normally is recorded as succeeded if no
  other attempt has claimed the run. The completion write is guarded by the lease token. A handler that
  sees the cancellation signal and simply returns, instead of raising, counts as returning normally.
  Handlers that stop early should call `context.cancellation.raise_if_cancelled()`.

Renewal settings on `DurableStackOptions` (validated at startup):

| Option | Default | Notes |
| --- | --- | --- |
| `lease_duration` | 30s | |
| `lease_renewal_interval` | `lease_duration / 3` | Must be less than `lease_duration`. |
| `lease_renewal_timeout` | `lease_renewal_interval / 2` | Per renewal call; must not exceed the interval. |
| `lease_safety_margin` | `max(lease_renewal_interval, lease_duration / 4)` | `interval + timeout + margin` must not exceed `lease_duration`. |

Failed or timed-out renewals are retried with jittered exponential backoff until the local deadline.
Renewal failures and stalls are logged at `WARNING`, lease loss and local-deadline cancellation at
`ERROR`, and a reclaim of an expired lease at `WARNING` on the reclaiming worker, all through the
`durablestack.core.processor` logger. Make sure your logging configuration captures that logger.

Set a distinct `worker_name` per process (for example host name plus process id) so log lines
identify the worker. Fencing no longer depends on it.

### Upgrading

**Stop all 1.x workers before upgrading to 2.0.0. Rolling upgrades are not supported.** A 1.x worker does not
issue a new lease token when it claims a run, and its writes check only the worker name, so it can overwrite
a 2.x lease if it runs against the same tables.

The schema bootstrap adds `lease_token` and `fencing_token` columns to the runs table (schema version 2)
on startup for every provider; existing rows get a fencing token of 0. PostgreSQL 13 or later is
required for `gen_random_uuid()`. Custom `DurableJobStore` implementations should accept the new
optional `lease_token` argument on `extend_lease`, `mark_succeeded`, and `mark_failed`, and issue a new
`lease_token` and an incremented `fencing_token` on every claim.

## Optional Hosted Eventing / Runtime-Control

When tenant credentials are configured, the runtime can publish telemetry and receive runtime-control commands.

```python
from durablestack.core.options import DurableStackOptions, EventingOptions
from durablestack import create_durable_stack

runtime = create_durable_stack(
    DurableStackOptions(
        eventing=EventingOptions(
            tenant_id="<tenant-id>",
            client_secret="<client-secret>",
            service_name="my-python-worker",
        ),
        include_error_detail_in_events=True,
    )
)
```

## Project Links

- Homepage: https://durablestack.com
- Documentation: https://docs.durablestack.com/docs/v1/python
- Comparisons: https://durablestack.com/alternatives
- Source: https://github.com/durablestackhq/durablestack-python
