from __future__ import annotations

import os
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import pytest

from durablestack.core.options import DurableStackOptions
from durablestack.postgres import PostgresDurableStackOptions, create_durable_stack_postgres

pytestmark = pytest.mark.asyncio


def _postgres_dsn() -> str | None:
    value = os.getenv("DURABLESTACK_TEST_POSTGRES_DSN")
    if value and value.strip():
        return value.strip()
    return None


@pytest.mark.skipif(_postgres_dsn() is None, reason="Set DURABLESTACK_TEST_POSTGRES_DSN to run Postgres tests")
async def test_postgres_enqueue_claim_and_succeed() -> None:
    dsn = _postgres_dsn()
    assert dsn is not None

    handle = await create_durable_stack_postgres(
        PostgresDurableStackOptions(connection_string=dsn, table_prefix="py_it_"),
    )
    store = handle.store
    try:
        run_id = (await store.enqueue("job-a", None, max_attempts=3)).run_id
        claimed = await store.claim_due_runs(
            worker_name="worker-1",
            batch_size=1,
            lease_duration=timedelta(seconds=30),
            now_utc=datetime.now(tz=UTC),
        )
        assert len(claimed) == 1
        assert claimed[0].run_id == run_id

        stale = await store.mark_succeeded(run_id, "worker-2", completed_at_utc=datetime.now(tz=UTC))
        assert stale is False

        current = await store.mark_succeeded(run_id, "worker-1", completed_at_utc=datetime.now(tz=UTC))
        assert current is True
    finally:
        await handle.close_store()


@pytest.mark.skipif(_postgres_dsn() is None, reason="Set DURABLESTACK_TEST_POSTGRES_DSN to run Postgres tests")
async def test_postgres_runtime_smoke_start_enqueue_stop() -> None:
    dsn = _postgres_dsn()
    assert dsn is not None

    handle = await create_durable_stack_postgres(
        PostgresDurableStackOptions(connection_string=dsn, table_prefix="py_rt_"),
        options=DurableStackOptions(
            worker_name="pg-runtime-smoke",
            poll_interval=timedelta(milliseconds=25),
            poll_jitter_enabled=False,
        ),
    )
    runtime = handle.runtime
    calls = {"count": 0}

    async def handler(payload: object) -> None:
        _ = payload
        calls["count"] += 1

    runtime.register_job("smoke-job", handler)
    await runtime.start()
    run_id = await runtime.enqueue("smoke-job", {"smoke": True})

    deadline = datetime.now(tz=UTC) + timedelta(seconds=6)
    while datetime.now(tz=UTC) < deadline and calls["count"] < 1:
        await asyncio_sleep(0.05)

    await runtime.stop()
    run = await runtime.get_run(run_id)
    assert run is not None
    assert run.status == "succeeded"

    await handle.close_store()


@pytest.mark.skipif(_postgres_dsn() is None, reason="Set DURABLESTACK_TEST_POSTGRES_DSN to run Postgres tests")
async def test_postgres_recurring_slot_unique_under_contention() -> None:
    dsn = _postgres_dsn()
    assert dsn is not None

    handle = await create_durable_stack_postgres(
        PostgresDurableStackOptions(connection_string=dsn, table_prefix="py_rec_"),
    )
    store = handle.store
    try:
        from durablestack.core.models import RecurringRegistration

        now = datetime.now(tz=UTC)
        registration = RecurringRegistration(
            name="pg-race",
            handler=lambda payload: payload,
            cron_expression="*/5 * * * *",
            time_zone="UTC",
            enabled=True,
            allow_concurrent_runs=True,
            max_attempts=3,
            retry_behavior="fixed",
            retry_initial_delay_seconds=5,
        )
        await store.upsert_recurring_job(registration, now)
        recurring = (await store.get_due_recurring_jobs(now, 1))[0]

        async def attempt_once() -> bool:
            return await store.try_materialize_recurring_run(
                recurring,
                registration,
                now + timedelta(minutes=5),
            )

        results = await gather_two(attempt_once, attempt_once)
        assert sum(1 for item in results if item) == 1
    finally:
        await handle.close_store()


async def asyncio_sleep(seconds: float) -> None:
    import asyncio

    await asyncio.sleep(seconds)


async def gather_two(
    first: Callable[[], Awaitable[bool]],
    second: Callable[[], Awaitable[bool]],
) -> list[bool]:
    import asyncio

    return await asyncio.gather(first(), second())


@pytest.mark.skipif(_postgres_dsn() is None, reason="Set DURABLESTACK_TEST_POSTGRES_DSN to run Postgres tests")
async def test_postgres_reclaim_issues_new_token_and_rejects_old_token() -> None:
    import uuid

    from test_lease_fencing import _assert_reclaim_fences_old_attempt

    dsn = _postgres_dsn()
    assert dsn is not None
    prefix = f"py_fence_{uuid.uuid4().hex[:8]}_"
    handle = await create_durable_stack_postgres(
        PostgresDurableStackOptions(connection_string=dsn, table_prefix=prefix),
    )
    try:
        await _assert_reclaim_fences_old_attempt(handle.store)
    finally:
        await handle.close_store()


@pytest.mark.skipif(_postgres_dsn() is None, reason="Set DURABLESTACK_TEST_POSTGRES_DSN to run Postgres tests")
async def test_postgres_upgrade_from_v1_schema_adds_fencing_columns() -> None:
    import uuid

    import asyncpg

    dsn = _postgres_dsn()
    assert dsn is not None
    prefix = f"py_up_{uuid.uuid4().hex[:8]}_"
    options = PostgresDurableStackOptions(connection_string=dsn, table_prefix=prefix)
    handle = await create_durable_stack_postgres(options)
    run_id = (await handle.store.enqueue("legacy", None, max_attempts=3)).run_id
    await handle.close_store()

    conn = await asyncpg.connect(dsn)
    try:
        runs = f"{prefix}durable_stack_job_runs"
        migrations = f"{prefix}durable_stack_schema_migrations"
        await conn.execute(f'alter table "{runs}" drop column lease_token, drop column fencing_token')
        await conn.execute(f'delete from "{migrations}" where version = 2')
    finally:
        await conn.close()

    upgraded = await create_durable_stack_postgres(options)
    try:
        claimed = await upgraded.store.claim_due_runs(
            worker_name="w",
            batch_size=1,
            lease_duration=timedelta(seconds=30),
            now_utc=datetime.now(tz=UTC),
        )
        assert [run.run_id for run in claimed] == [run_id]
        assert claimed[0].fencing_token == 1
        assert claimed[0].lease_token
    finally:
        await upgraded.close_store()
