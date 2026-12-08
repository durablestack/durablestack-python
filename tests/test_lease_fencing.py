"""Lease fencing: new token per claim, cancellation on lease loss, local lease deadline."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from durablestack.core.event_sink import InMemoryEventSink
from durablestack.core.models import DurableStackLeaseLostError, JobContext, JobRun
from durablestack.core.options import DurableStackOptions, RetryOptions, normalize_options
from durablestack.providers.inmemory import InMemoryDurableJobStore
from durablestack.runtime.factory import create_durable_stack_with_store
from durablestack.sqlite import SqliteDurableJobStore, SqliteDurableStackOptions

PROCESSOR_LOGGER = "durablestack.core.processor"


def _now() -> datetime:
    return datetime.now(tz=UTC)


@dataclass
class FlakyStore(InMemoryDurableJobStore):
    """In-memory store whose lease renewal can be made to fail, stall, or block."""

    renew_behavior: Callable[[int], Any] | None = None
    renew_calls: int = 0
    _never: asyncio.Event | None = field(default=None)

    async def extend_lease(
        self,
        run_id: str,
        worker_name: str,
        lease_duration: timedelta,
        now_utc: datetime,
        lease_token: str | None = None,
    ) -> bool:
        self.renew_calls += 1
        if self.renew_behavior is not None:
            action = self.renew_behavior(self.renew_calls)
            if action == "raise":
                raise ConnectionError("simulated renewal failure")
            if action == "hang":
                if self._never is None:
                    self._never = asyncio.Event()
                await self._never.wait()
            if action == "block":
                time.sleep(1.0)  # noqa: ASYNC251 - holds the loop like a stalled blocking driver
        return await InMemoryDurableJobStore.extend_lease(
            self, run_id, worker_name, lease_duration, now_utc, lease_token=lease_token
        )


def _options(**overrides: Any) -> DurableStackOptions:
    values: dict[str, Any] = {
        "poll_interval": timedelta(milliseconds=20),
        "poll_jitter_enabled": False,
        "lease_duration": timedelta(milliseconds=600),
        "max_concurrent_runs": 1,
        "retry": RetryOptions(max_attempts=1, delay=timedelta(seconds=0), jitter_enabled=False),
    }
    values.update(overrides)
    return DurableStackOptions(**values)


async def _wait_for(predicate: Callable[[], bool], timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met before timeout")


# --- store level: every claim issues a new token and a higher fencing token -------------------


async def _assert_reclaim_fences_old_attempt(store: Any) -> None:
    start = _now()
    run_id = (await store.schedule("fence-job", None, start, max_attempts=5)).run_id

    first = (await store.claim_due_runs("same-worker", 1, timedelta(seconds=1), start))[0]
    assert first.lease_token
    assert first.fencing_token == 1
    assert first.reclaimed is False

    # Lease expires; the SAME worker name reclaims it (default worker_name is shared by all nodes).
    later = start + timedelta(seconds=5)
    second = (await store.claim_due_runs("same-worker", 1, timedelta(seconds=30), later))[0]
    assert second.run_id == run_id
    assert second.lease_token and second.lease_token != first.lease_token
    assert second.fencing_token == 2
    assert second.attempt == first.attempt + 1
    assert second.reclaimed is True

    # The old attempt's token is rejected everywhere.
    assert await store.extend_lease(run_id, "same-worker", timedelta(seconds=30), later, lease_token=first.lease_token) is False
    assert await store.mark_succeeded(run_id, "same-worker", later, lease_token=first.lease_token) is False
    assert (
        await store.mark_failed(
            run_id, "same-worker", "boom", later, True, later, lease_token=first.lease_token
        )
        is False
    )

    # Terminal failure (should_retry False) is guarded by the token too.
    assert (
        await store.mark_failed(
            run_id, "same-worker", "boom", later, False, None, lease_token=first.lease_token
        )
        is False
    )
    still_leased = await store.get_run(run_id)
    assert still_leased is not None and still_leased.status == "leased"
    assert still_leased.lease_token == second.lease_token

    # The current attempt's token is accepted.
    assert await store.extend_lease(run_id, "same-worker", timedelta(seconds=30), later, lease_token=second.lease_token) is True
    assert await store.mark_succeeded(run_id, "same-worker", later, lease_token=second.lease_token) is True
    stored = await store.get_run(run_id)
    assert stored is not None and stored.status == "succeeded"
    assert stored.fencing_token == 2


@pytest.mark.asyncio
async def test_inmemory_reclaim_issues_new_token_and_rejects_old_token() -> None:
    await _assert_reclaim_fences_old_attempt(InMemoryDurableJobStore())


@pytest.mark.asyncio
async def test_sqlite_reclaim_issues_new_token_and_rejects_old_token(tmp_path: Any) -> None:
    store = SqliteDurableJobStore(
        SqliteDurableStackOptions(database_path=str(tmp_path / "fence.sqlite3"), table_prefix="fence_")
    )
    await store.open()
    try:
        await _assert_reclaim_fences_old_attempt(store)
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_retry_claim_also_issues_new_token_and_fencing_token() -> None:
    store = InMemoryDurableJobStore()
    start = _now()
    run_id = (await store.schedule("retry-job", None, start, max_attempts=3)).run_id
    first = (await store.claim_due_runs("w", 1, timedelta(seconds=30), start))[0]
    assert await store.mark_failed(run_id, "w", "x", start, True, start, lease_token=first.lease_token)
    second = (await store.claim_due_runs("w", 1, timedelta(seconds=30), start + timedelta(seconds=1)))[0]
    assert second.lease_token != first.lease_token
    assert second.fencing_token == first.fencing_token + 1
    assert second.reclaimed is False


@pytest.mark.asyncio
async def test_sqlite_upgrade_from_v1_schema_adds_fencing_columns(tmp_path: Any) -> None:
    path = str(tmp_path / "upgrade.sqlite3")
    options = SqliteDurableStackOptions(database_path=path, table_prefix="up_")
    store = SqliteDurableJobStore(options)
    await store.open()
    run_id = (await store.enqueue("legacy", None, max_attempts=3)).run_id
    await store.close()

    # Roll the database back to the v1 shape.
    conn = sqlite3.connect(path)
    conn.execute('alter table "up_durable_stack_job_runs" drop column lease_token')
    conn.execute('alter table "up_durable_stack_job_runs" drop column fencing_token')
    conn.execute('delete from "up_durable_stack_schema_migrations" where version = 2')
    conn.commit()
    conn.close()

    upgraded = SqliteDurableJobStore(options)
    await upgraded.open()
    try:
        claimed = await upgraded.claim_due_runs("w", 1, timedelta(seconds=30), _now())
        assert [run.run_id for run in claimed] == [run_id]
        assert claimed[0].fencing_token == 1
        assert claimed[0].lease_token
    finally:
        await upgraded.close()

    conn = sqlite3.connect(path)
    versions = [row[0] for row in conn.execute('select version from "up_durable_stack_schema_migrations" order by version')]
    conn.close()
    assert versions == [1, 2]


# --- options ---------------------------------------------------------------------------------


def test_safety_margin_default_is_at_least_a_quarter_of_the_lease() -> None:
    resolved = normalize_options(
        DurableStackOptions(
            lease_duration=timedelta(seconds=60), lease_renewal_interval=timedelta(seconds=6)
        )
    )
    assert resolved.lease_safety_margin == timedelta(seconds=15)


def test_lease_renewal_defaults_are_derived_from_lease_duration() -> None:
    resolved = normalize_options(DurableStackOptions(lease_duration=timedelta(seconds=30)))
    assert resolved.lease_renewal_interval == timedelta(seconds=10)
    assert resolved.lease_renewal_timeout == timedelta(seconds=5)
    assert resolved.lease_safety_margin == timedelta(seconds=10)


@pytest.mark.parametrize(
    "overrides",
    [
        {"lease_renewal_interval": timedelta(seconds=30)},
        {"lease_renewal_interval": timedelta(seconds=0)},
        {"lease_renewal_timeout": timedelta(seconds=11)},
        {"lease_safety_margin": timedelta(seconds=0)},
        {"lease_renewal_interval": timedelta(seconds=20), "lease_renewal_timeout": timedelta(seconds=5)},
        {"lease_renewal_interval": timedelta(seconds=13)},  # margin defaults to the interval
    ],
)
def test_invalid_lease_renewal_settings_are_rejected(overrides: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        normalize_options(DurableStackOptions(lease_duration=timedelta(seconds=30), **overrides))


# --- runtime: lease loss cancels the attempt --------------------------------------------------


@pytest.mark.asyncio
async def test_job_context_exposes_lease_token_fencing_token_and_attempt() -> None:
    store = InMemoryDurableJobStore()
    runtime = create_durable_stack_with_store(store=store, options=_options())
    seen: list[JobContext] = []

    async def handler(payload: object, context: JobContext) -> None:
        seen.append(context)

    runtime.register_job("ctx-job", handler)
    await runtime.start()
    try:
        run_id = await runtime.enqueue("ctx-job", None)
        await _wait_for(lambda: len(seen) == 1)
    finally:
        await runtime.stop()

    context = seen[0]
    assert context.run_id == run_id
    assert context.attempt == 1
    assert context.fencing_token == 1
    assert context.lease_token
    assert context.cancellation.is_cancelled is False


@pytest.mark.asyncio
async def test_renewal_finding_lease_taken_cancels_old_attempt_immediately(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=PROCESSOR_LOGGER)
    store = FlakyStore()
    runtime = create_durable_stack_with_store(
        store=store,
        options=_options(
            lease_duration=timedelta(seconds=3),
            retry=RetryOptions(max_attempts=3, delay=timedelta(seconds=0), jitter_enabled=False),
        ),
    )
    started = asyncio.Event()
    contexts: list[JobContext] = []
    cancelled_at: list[float] = []

    async def handler(payload: object, context: JobContext) -> None:
        contexts.append(context)
        started.set()
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled_at.append(time.monotonic())
            raise

    runtime.register_job("taken-job", handler)
    await runtime.start()
    try:
        run_id = await runtime.enqueue("taken-job", None)
        await asyncio.wait_for(started.wait(), 3)
        old = contexts[0]

        # Another worker (same default worker name) reclaims after observing an expired lease.
        reclaimed_at = time.monotonic()
        taken = await store.claim_due_runs(
            "durablestack-python", 1, timedelta(seconds=30), _now() + timedelta(seconds=10)
        )
        assert taken and taken[0].fencing_token == 2

        # Next renewal (interval = 1s) sees the token mismatch and cancels well before the deadline (2s).
        await _wait_for(lambda: bool(cancelled_at), timeout=3)
        assert cancelled_at[0] - reclaimed_at < 1.6
        assert old.cancellation.is_cancelled
        assert old.cancellation.reason == "lease_lost"
        assert "another attempt" in (old.cancellation.detail or "")
        with pytest.raises(DurableStackLeaseLostError) as raised:
            old.cancellation.raise_if_cancelled()
        assert raised.value.reason == "lease_lost"
        assert raised.value.fencing_token == 1
    finally:
        await runtime.stop()

    stored = await store.get_run(run_id)
    assert stored is not None
    assert stored.status == "leased"  # the stale attempt did not complete or fail the run
    assert stored.lease_token == taken[0].lease_token
    messages = [r.getMessage() for r in caplog.records]
    assert any("Lease lost for run" in m for m in messages)
    assert any("discarding result" in m for m in messages)


@pytest.mark.asyncio
async def test_renewal_failures_cancel_at_local_deadline_before_lease_expiry(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=PROCESSOR_LOGGER)
    store = FlakyStore(renew_behavior=lambda _n: "raise")
    runtime = create_durable_stack_with_store(store=store, options=_options())
    contexts: list[JobContext] = []
    started_at: list[float] = []
    cancelled_at: list[float] = []

    async def handler(payload: object, context: JobContext) -> None:
        contexts.append(context)
        started_at.append(time.monotonic())
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled_at.append(time.monotonic())
            raise

    runtime.register_job("failing-renewal", handler)
    await runtime.start()
    try:
        run_id = await runtime.enqueue("failing-renewal", None)
        await _wait_for(lambda: bool(cancelled_at), timeout=3)
    finally:
        await runtime.stop()

    # lease 0.6s, margin 0.2s -> cancelled ~0.4s after claim, before the lease could expire.
    elapsed = cancelled_at[0] - started_at[0]
    assert elapsed < 0.6
    assert store.renew_calls >= 2  # retried with backoff before giving up
    assert contexts[0].cancellation.reason == "deadline_exceeded"
    messages = [r.getMessage() for r in caplog.records]
    assert any("failed" in m and "simulated renewal failure" in m for m in messages)
    assert any("Local lease deadline reached" in m for m in messages)
    stored = await store.get_run(run_id)
    assert stored is not None and stored.status != "succeeded"


@pytest.mark.asyncio
async def test_stalled_renewal_times_out_and_deadline_cancels(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=PROCESSOR_LOGGER)
    store = FlakyStore(renew_behavior=lambda _n: "hang")
    runtime = create_durable_stack_with_store(store=store, options=_options())
    contexts: list[JobContext] = []
    started_at: list[float] = []
    cancelled_at: list[float] = []

    async def handler(payload: object, context: JobContext) -> None:
        contexts.append(context)
        started_at.append(time.monotonic())
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled_at.append(time.monotonic())
            raise

    runtime.register_job("stalled-renewal", handler)
    await runtime.start()
    try:
        await runtime.enqueue("stalled-renewal", None)
        await _wait_for(lambda: bool(cancelled_at), timeout=3)
    finally:
        await runtime.stop()

    assert cancelled_at[0] - started_at[0] < 0.6
    assert contexts[0].cancellation.reason == "deadline_exceeded"
    assert any("stalled" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_blocking_renewal_stall_still_signals_sync_handler_before_lease_expiry() -> None:
    store = FlakyStore(renew_behavior=lambda _n: "block")
    runtime = create_durable_stack_with_store(store=store, options=_options())
    observed: dict[str, float] = {}
    done = threading.Event()

    def handler(payload: object, context: JobContext) -> None:
        observed["start"] = time.monotonic()
        if context.cancellation.wait(timeout=5):
            observed["cancelled"] = time.monotonic()
        done.set()

    runtime.register_job("blocked-renewal", handler)
    await runtime.start()
    try:
        await runtime.enqueue("blocked-renewal", None)
        await _wait_for(done.is_set, timeout=6)
    finally:
        await runtime.stop()

    # The event loop was blocked for 1s by the renewal call; the deadline timer fired anyway.
    assert "cancelled" in observed
    assert observed["cancelled"] - observed["start"] < 0.6


@pytest.mark.asyncio
async def test_transient_renewal_failure_is_retried_and_job_completes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING, logger=PROCESSOR_LOGGER)
    store = FlakyStore(renew_behavior=lambda n: "raise" if n == 1 else None)
    runtime = create_durable_stack_with_store(store=store, options=_options())
    contexts: list[JobContext] = []

    async def handler(payload: object, context: JobContext) -> None:
        contexts.append(context)
        await asyncio.sleep(1.0)  # longer than the lease; must survive via renewals

    runtime.register_job("recovering-renewal", handler)
    await runtime.start()
    try:
        run_id = await runtime.enqueue("recovering-renewal", None)

        async def succeeded() -> bool:
            run = await store.get_run(run_id)
            return run is not None and run.status == "succeeded"

        deadline = time.monotonic() + 4
        while not await succeeded():
            assert time.monotonic() < deadline, "job did not complete"
            await asyncio.sleep(0.02)
    finally:
        await runtime.stop()

    assert contexts[0].cancellation.is_cancelled is False
    messages = [r.getMessage() for r in caplog.records]
    assert any("simulated renewal failure" in m for m in messages)
    assert any("recovered" in m for m in messages)


@pytest.mark.asyncio
async def test_reclaiming_worker_logs_takeover(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=PROCESSOR_LOGGER)
    store = InMemoryDurableJobStore()
    sink = InMemoryEventSink()
    past = _now() - timedelta(seconds=30)
    run_id = (await store.schedule("orphaned", None, past, max_attempts=3)).run_id
    orphan = (await store.claim_due_runs("crashed-worker", 1, timedelta(seconds=1), past))[0]

    runtime = create_durable_stack_with_store(store=store, options=_options(), sinks=[sink])
    seen: list[JobContext] = []

    async def handler(payload: object, context: JobContext) -> None:
        seen.append(context)

    runtime.register_job("orphaned", handler)
    await runtime.start()
    try:
        await _wait_for(lambda: len(seen) == 1)
    finally:
        await runtime.stop()

    assert seen[0].run_id == run_id
    assert seen[0].fencing_token == orphan.fencing_token + 1
    assert seen[0].lease_token != orphan.lease_token
    assert any("Reclaimed run" in r.getMessage() and "attempt 1 -> 2" in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_same_worker_reclaim_cancels_its_own_older_attempt() -> None:
    """A single-instance app whose own lease lapsed must not run two copies of the job."""

    store = FlakyStore(renew_behavior=lambda _n: "hang")
    runtime = create_durable_stack_with_store(
        store=store,
        options=_options(
            lease_duration=timedelta(milliseconds=600),
            lease_safety_margin=timedelta(milliseconds=50),
            lease_renewal_timeout=timedelta(milliseconds=200),
            retry=RetryOptions(max_attempts=3, delay=timedelta(seconds=0), jitter_enabled=False),
            max_concurrent_runs=2,
        ),
    )
    contexts: list[JobContext] = []

    async def handler(payload: object, context: JobContext) -> None:
        contexts.append(context)
        await asyncio.sleep(10)

    runtime.register_job("self-reclaim", handler)
    await runtime.start()
    try:
        await runtime.enqueue("self-reclaim", None)
        await _wait_for(lambda: len(contexts) >= 2, timeout=4)
    finally:
        await runtime.stop()

    first, second = contexts[0], contexts[1]
    assert first.cancellation.is_cancelled
    assert second.fencing_token > first.fencing_token
    assert second.lease_token != first.lease_token


@dataclass
class CompletionRecordingStore(InMemoryDurableJobStore):
    """In-memory store that records the lease_token passed to every completion write."""

    succeeded_calls: list[tuple[str, str | None, bool]] = field(default_factory=list)
    failed_calls: list[tuple[str, str | None, bool]] = field(default_factory=list)
    claimed_tokens: dict[str, str | None] = field(default_factory=dict)

    async def claim_due_runs(
        self,
        worker_name: str,
        batch_size: int,
        lease_duration: timedelta,
        now_utc: datetime,
    ) -> list[JobRun]:
        claimed = await InMemoryDurableJobStore.claim_due_runs(
            self, worker_name, batch_size, lease_duration, now_utc
        )
        for run in claimed:
            self.claimed_tokens[run.run_id] = run.lease_token
        return claimed

    async def mark_succeeded(
        self,
        run_id: str,
        worker_name: str,
        completed_at_utc: datetime,
        lease_token: str | None = None,
    ) -> bool:
        accepted = await InMemoryDurableJobStore.mark_succeeded(
            self, run_id, worker_name, completed_at_utc, lease_token=lease_token
        )
        self.succeeded_calls.append((run_id, lease_token, accepted))
        return accepted

    async def mark_failed(
        self,
        run_id: str,
        worker_name: str,
        error_message: str,
        completed_at_utc: datetime,
        should_retry: bool,
        retry_at_utc: datetime | None,
        lease_token: str | None = None,
    ) -> bool:
        accepted = await InMemoryDurableJobStore.mark_failed(
            self,
            run_id,
            worker_name,
            error_message,
            completed_at_utc,
            should_retry,
            retry_at_utc,
            lease_token=lease_token,
        )
        self.failed_calls.append((run_id, lease_token, accepted))
        return accepted


@pytest.mark.asyncio
async def test_completion_writes_send_the_claim_lease_token() -> None:
    store = CompletionRecordingStore()
    runtime = create_durable_stack_with_store(store=store, options=_options(max_concurrent_runs=2))

    async def ok_handler(payload: object) -> None:
        return None

    async def failing_handler(payload: object) -> None:
        raise RuntimeError("handler failed")

    runtime.register_job("complete-ok", ok_handler)
    runtime.register_job("complete-fail", failing_handler)
    await runtime.start()
    try:
        ok_id = await runtime.enqueue("complete-ok", None)
        fail_id = await runtime.enqueue("complete-fail", None)
        await _wait_for(lambda: bool(store.succeeded_calls) and bool(store.failed_calls))
    finally:
        await runtime.stop()

    assert store.claimed_tokens[ok_id]
    assert store.succeeded_calls == [(ok_id, store.claimed_tokens[ok_id], True)]
    assert store.claimed_tokens[fail_id]
    assert store.failed_calls == [(fail_id, store.claimed_tokens[fail_id], True)]


@pytest.mark.asyncio
async def test_stale_attempt_completion_is_rejected_end_to_end() -> None:
    """An old attempt whose lease was reclaimed must not complete the run, even if it finishes."""

    store = CompletionRecordingStore()
    runtime = create_durable_stack_with_store(
        store=store,
        options=_options(
            lease_duration=timedelta(seconds=6),
            retry=RetryOptions(max_attempts=3, delay=timedelta(seconds=0), jitter_enabled=False),
        ),
    )
    started = asyncio.Event()
    release = asyncio.Event()
    contexts: list[JobContext] = []

    async def handler(payload: object, context: JobContext) -> None:
        contexts.append(context)
        started.set()
        await release.wait()

    runtime.register_job("stale-complete", handler)
    await runtime.start()
    try:
        run_id = await runtime.enqueue("stale-complete", None)
        await asyncio.wait_for(started.wait(), 3)

        # Another worker (same worker name) reclaims the run after its lease expires.
        taken = await store.claim_due_runs(
            "durablestack-python", 1, timedelta(seconds=60), _now() + timedelta(seconds=60)
        )
        assert len(taken) == 1 and taken[0].fencing_token == 2
        release.set()

        # The old handler finished and tried to complete with its own (old) lease token.
        await _wait_for(lambda: bool(store.succeeded_calls))
        assert store.succeeded_calls == [(run_id, contexts[0].lease_token, False)]
        assert contexts[0].lease_token != taken[0].lease_token

        stored = await store.get_run(run_id)
        assert stored is not None
        assert stored.status == "leased"
        assert stored.lease_token == taken[0].lease_token
        assert stored.fencing_token == 2
    finally:
        await runtime.stop()


@pytest.mark.asyncio
async def test_handler_that_finishes_after_local_deadline_still_records_success() -> None:
    """deadline_exceeded + handler returned normally: the token-guarded completion is still tried."""

    store = FlakyStore(renew_behavior=lambda _n: "raise")
    runtime = create_durable_stack_with_store(
        store=store,
        options=_options(
            retry=RetryOptions(max_attempts=3, delay=timedelta(seconds=0), jitter_enabled=False)
        ),
    )
    contexts: list[JobContext] = []

    def handler(payload: object, context: JobContext) -> None:
        # Sync handlers run in a worker thread and are not interrupted by the deadline.
        contexts.append(context)
        context.cancellation.wait(timeout=5)
        time.sleep(0.05)

    runtime.register_job("finish-after-deadline", handler)
    await runtime.start()
    try:
        run_id = await runtime.enqueue("finish-after-deadline", None)

        async def succeeded() -> bool:
            run = await store.get_run(run_id)
            return run is not None and run.status == "succeeded"

        deadline = time.monotonic() + 4
        while not await succeeded():
            assert time.monotonic() < deadline, "completed result was not recorded"
            await asyncio.sleep(0.02)
    finally:
        await runtime.stop()

    assert contexts[0].cancellation.reason == "deadline_exceeded"


@pytest.mark.asyncio
async def test_cancelled_async_handler_after_local_deadline_is_not_recorded_as_success() -> None:
    store = FlakyStore(renew_behavior=lambda _n: "raise")
    runtime = create_durable_stack_with_store(store=store, options=_options())
    contexts: list[JobContext] = []

    async def handler(payload: object, context: JobContext) -> None:
        contexts.append(context)
        await asyncio.sleep(10)

    runtime.register_job("cancelled-after-deadline", handler)
    await runtime.start()
    try:
        run_id = await runtime.enqueue("cancelled-after-deadline", None)
        await _wait_for(lambda: bool(contexts) and contexts[0].cancellation.is_cancelled, timeout=3)
        await asyncio.sleep(0.2)
    finally:
        await runtime.stop()

    assert contexts[0].cancellation.reason == "deadline_exceeded"
    stored = await store.get_run(run_id)
    assert stored is not None and stored.status != "succeeded"
