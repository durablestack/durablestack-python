"""Core processor loop for claim/execute/retry/materialization behavior."""

from __future__ import annotations

import asyncio
import inspect
import logging
import random
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from .abstractions import DurableJobStore, DurableStackEventSink
from .constants import (
    EVENT_TYPE_JOB_CLAIMED,
    EVENT_TYPE_JOB_FAILED,
    EVENT_TYPE_JOB_RETRIED,
    EVENT_TYPE_JOB_STARTED,
    EVENT_TYPE_JOB_SUCCEEDED,
    EVENT_TYPE_RETRY_SCHEDULED,
    EVENT_VERSION,
)
from .cron import get_next_occurrence_utc
from .models import (
    JobContext,
    JobRegistration,
    JobRun,
    LeaseCancellation,
    LeaseLossReason,
    RecurringRegistration,
)
from .options import DurableStackOptions
from .registry import InMemoryDurableJobRegistry
from .utils import (
    deserialize_payload,
    generate_id,
    to_seconds,
    utc_now,
    with_jitter,
)

_logger = logging.getLogger(__name__)


def _sanitize_error_message(error: Exception, include_error_detail: bool) -> str | None:
    if include_error_detail:
        return str(error)
    return None


@dataclass(slots=True)
class DurableStackProcessor:
    """Executes one polling cycle and manages in-flight job tasks."""

    store: DurableJobStore
    registry: InMemoryDurableJobRegistry
    options: DurableStackOptions
    sinks: list[DurableStackEventSink]
    _in_flight: set[asyncio.Task[None]] = field(default_factory=set)
    _next_retention_sweep_at_utc: datetime = field(default_factory=utc_now)
    _handler_arity_cache: dict[int, int] = field(default_factory=dict)
    _active_keepers: dict[str, _LeaseKeeper] = field(default_factory=dict)

    async def initialize_recurring_jobs(self) -> None:
        now = utc_now()
        existing = await self.store.get_recurring_jobs(include_disabled=True)
        existing_names = {row.job_name for row in existing}

        for registration in self.registry.get_all_recurring():
            if registration.name in existing_names:
                continue
            next_run = get_next_occurrence_utc(
                registration.cron_expression,
                registration.time_zone,
                now,
            )
            await self.store.upsert_recurring_job(registration, next_run)

    async def process_once(self, stop_event: asyncio.Event) -> int:
        if stop_event.is_set():
            return 0

        await self._prune_historical_runs_if_due()
        await self._materialize_due_recurring_runs()

        available = max(0, self.options.max_concurrent_runs - len(self._in_flight))
        if available <= 0:
            return 0

        claim_count = max(1, min(available, self.options.claim_batch_size))
        # The lease expiry is computed from this wall-clock reading, so the local lease deadline is
        # anchored to the monotonic reading taken at the same moment.
        claim_started_monotonic = time.monotonic()
        now = utc_now()
        claimed = await self.store.claim_due_runs(
            worker_name=self.options.worker_name,
            batch_size=claim_count,
            lease_duration=self.options.lease_duration,
            now_utc=now,
        )

        for run in claimed:
            previous = self._active_keepers.get(run.run_id)
            if previous is not None:
                # This worker reclaimed a run it is still executing: stop the older local attempt now.
                previous.mark_lost("lease_lost", "the run was reclaimed by a newer attempt on this worker")
            if run.reclaimed:
                _logger.warning(
                    "Reclaimed run '%s' (job '%s') after its lease expired: attempt %d -> %d, "
                    "fencing token %d, worker '%s'. The previous attempt may still be running "
                    "until it notices the lease loss.",
                    run.run_id,
                    run.job_name,
                    run.attempt - 1,
                    run.attempt,
                    run.fencing_token,
                    self.options.worker_name,
                )
            await self._publish_event(
                {
                    "eventId": generate_id(),
                    "eventType": EVENT_TYPE_JOB_CLAIMED,
                    "eventVersion": EVENT_VERSION,
                    "occurredAtUtc": utc_now().isoformat(),
                    "runId": run.run_id,
                    "jobName": run.job_name,
                    "attempt": run.attempt,
                    "maxAttempts": run.max_attempts,
                    "workerName": self.options.worker_name,
                }
            )
            task = asyncio.create_task(self._execute_run_safely(run, claim_started_monotonic, stop_event))
            self._in_flight.add(task)
            task.add_done_callback(self._in_flight.discard)

        return len(claimed)

    async def drain_in_flight_runs(self, timeout: timedelta) -> None:
        if not self._in_flight:
            return

        done, pending = await asyncio.wait(
            self._in_flight,
            timeout=max(0.0, to_seconds(timeout)),
        )
        _ = done
        for task in pending:
            task.cancel()

    @property
    def in_flight_count(self) -> int:
        return len(self._in_flight)

    async def _execute_run_safely(
        self,
        run: JobRun,
        claim_started_monotonic: float,
        stop_event: asyncio.Event,
    ) -> None:
        try:
            await self._execute_run(run, claim_started_monotonic, stop_event)
        except Exception:
            _logger.exception("Unexpected error while executing run '%s'", run.run_id)
            return

    async def _execute_run(
        self,
        run: JobRun,
        claim_started_monotonic: float,
        stop_event: asyncio.Event,
    ) -> None:
        registration = self.registry.get_job(run.job_name)
        recurring_registration = self.registry.get_recurring(run.job_name)
        selected: JobRegistration | RecurringRegistration | None = registration or recurring_registration
        started = utc_now()

        await self._publish_event(
            {
                "eventId": generate_id(),
                "eventType": EVENT_TYPE_JOB_STARTED,
                "eventVersion": EVENT_VERSION,
                "occurredAtUtc": started.isoformat(),
                "runId": run.run_id,
                "jobName": run.job_name,
                "attempt": run.attempt,
                "maxAttempts": run.max_attempts,
                "workerName": self.options.worker_name,
            }
        )

        cancellation = LeaseCancellation(run.run_id, run.attempt, run.fencing_token)
        # Per-attempt stop signal handed to 3-argument handlers: set on runtime stop and on lease loss.
        run_stop_event = asyncio.Event()
        handler_task: asyncio.Future[Any] | None = None
        cancel_handler_on_loss = False

        def on_lease_lost() -> None:
            run_stop_event.set()
            if cancel_handler_on_loss and handler_task is not None and not handler_task.done():
                handler_task.cancel()

        keeper = _LeaseKeeper(
            store=self.store,
            options=self.options,
            run=run,
            cancellation=cancellation,
            claim_started_monotonic=claim_started_monotonic,
            on_lost=on_lease_lost,
        )
        self._active_keepers[run.run_id] = keeper
        keeper.start()

        async def forward_runtime_stop() -> None:
            await stop_event.wait()
            run_stop_event.set()

        stop_forwarder = asyncio.create_task(forward_runtime_stop())
        try:
            if selected is None:
                raise RuntimeError(f"No registered job named '{run.job_name}'.")

            payload = deserialize_payload(run.payload_json)
            context = JobContext(
                run_id=run.run_id,
                job_name=run.job_name,
                attempt=run.attempt,
                max_attempts=run.max_attempts,
                payload=payload,
                lease_token=run.lease_token,
                fencing_token=run.fencing_token,
                cancellation=cancellation,
            )
            arity = self._resolve_handler_arity(selected.handler)
            cancel_handler_on_loss = asyncio.iscoroutinefunction(selected.handler)
            handler_task = asyncio.ensure_future(
                _invoke_handler(selected.handler, arity, payload, context, run_stop_event)
            )
            if keeper.lost:
                on_lease_lost()
            handler_returned = False
            try:
                await handler_task
                handler_returned = True
            except asyncio.CancelledError:
                current = asyncio.current_task()
                if not keeper.lost or (current is not None and current.cancelling() > 0):
                    raise

            if keeper.lost and not (handler_returned and keeper.lost_code == "deadline_exceeded"):
                # The handler was cancelled, or the lease was taken by another attempt.
                self._log_discarded_result(run, keeper.lost_reason)
                return
            # A handler that returned normally has finished its work. After a local deadline
            # abort the lease may still be ours in the store, so the token-guarded write below
            # records success only if no other claim happened, instead of re-running the work.

            marked = await self.store.mark_succeeded(
                run.run_id,
                self.options.worker_name,
                utc_now(),
                lease_token=run.lease_token,
            )
            if not marked:
                self._log_discarded_result(run, "the lease was no longer held when completing")
                return
            await self._publish_event(
                {
                    "eventId": generate_id(),
                    "eventType": EVENT_TYPE_JOB_SUCCEEDED,
                    "eventVersion": EVENT_VERSION,
                    "occurredAtUtc": utc_now().isoformat(),
                    "runId": run.run_id,
                    "jobName": run.job_name,
                    "attempt": run.attempt,
                    "maxAttempts": run.max_attempts,
                    "workerName": self.options.worker_name,
                    "durationMs": int((utc_now() - started).total_seconds() * 1000),
                }
            )
        except Exception as exc:  # noqa: BLE001
            if keeper.lost:
                self._log_discarded_result(run, keeper.lost_reason)
                return
            if stop_event.is_set():
                return

            should_retry = run.attempt < run.max_attempts
            retry_seconds = self._calculate_retry_seconds(run.attempt, selected)
            retry_at = utc_now() + timedelta(seconds=retry_seconds) if should_retry else None
            marked = await self.store.mark_failed(
                run_id=run.run_id,
                worker_name=self.options.worker_name,
                error_message=str(exc),
                completed_at_utc=utc_now(),
                should_retry=should_retry,
                retry_at_utc=retry_at,
                lease_token=run.lease_token,
            )
            if not marked:
                self._log_discarded_result(run, "the lease was no longer held when recording the failure")
            if marked:
                await self._publish_event(
                    {
                        "eventId": generate_id(),
                        "eventType": EVENT_TYPE_JOB_FAILED,
                        "eventVersion": EVENT_VERSION,
                        "occurredAtUtc": utc_now().isoformat(),
                        "runId": run.run_id,
                        "jobName": run.job_name,
                        "attempt": run.attempt,
                        "maxAttempts": run.max_attempts,
                        "workerName": self.options.worker_name,
                        "errorType": type(exc).__name__,
                        "errorMessage": _sanitize_error_message(
                            exc,
                            self.options.include_error_detail_in_events,
                        ),
                        "durationMs": int((utc_now() - started).total_seconds() * 1000),
                        "retryAtUtc": retry_at.isoformat() if retry_at is not None else None,
                    }
                )
                if should_retry and retry_at is not None:
                    await self._publish_event(
                        {
                            "eventId": generate_id(),
                            "eventType": EVENT_TYPE_JOB_RETRIED,
                            "eventVersion": EVENT_VERSION,
                            "occurredAtUtc": utc_now().isoformat(),
                            "runId": run.run_id,
                            "jobName": run.job_name,
                            "attempt": run.attempt,
                            "maxAttempts": run.max_attempts,
                            "workerName": self.options.worker_name,
                            "retryAtUtc": retry_at.isoformat(),
                        }
                    )
                    await self._publish_event(
                        {
                            "eventId": generate_id(),
                            "eventType": EVENT_TYPE_RETRY_SCHEDULED,
                            "eventVersion": EVENT_VERSION,
                            "occurredAtUtc": utc_now().isoformat(),
                            "runId": run.run_id,
                            "jobName": run.job_name,
                            "attempt": run.attempt,
                            "maxAttempts": run.max_attempts,
                            "workerName": self.options.worker_name,
                            "retryAtUtc": retry_at.isoformat(),
                        }
                    )
        finally:
            stop_forwarder.cancel()
            await keeper.stop()
            if self._active_keepers.get(run.run_id) is keeper:
                del self._active_keepers[run.run_id]

    def _log_discarded_result(self, run: JobRun, reason: str | None) -> None:
        _logger.warning(
            "Run '%s' (job '%s') attempt %d, fencing token %d: lease lost (%s); discarding result.",
            run.run_id,
            run.job_name,
            run.attempt,
            run.fencing_token,
            reason or "unknown",
        )

    async def _materialize_due_recurring_runs(self) -> None:
        now = utc_now()
        due = await self.store.get_due_recurring_jobs(now_utc=now, batch_size=100)
        for recurring in due:
            registration = self.registry.get_recurring(recurring.job_name)
            if registration is None:
                continue
            next_run = get_next_occurrence_utc(
                recurring.cron_expression,
                recurring.time_zone,
                recurring.next_run_at_utc,
            )
            if self.options.recurring.catch_up_policy == "skip_missed":
                while next_run <= now:
                    next_run = get_next_occurrence_utc(
                        recurring.cron_expression,
                        recurring.time_zone,
                        next_run,
                    )
            await self.store.try_materialize_recurring_run(recurring, registration, next_run)

    async def _prune_historical_runs_if_due(self) -> None:
        if not self.options.retention_enabled:
            return
        now = utc_now()
        if now < self._next_retention_sweep_at_utc:
            return

        self._next_retention_sweep_at_utc = now + self.options.retention_sweep_interval
        await self.store.prune_historical_runs(
            completed_before_utc=now - self.options.retention_max_age,
            batch_size=self.options.retention_delete_batch_size,
        )

    def _calculate_retry_seconds(
        self,
        attempt: int,
        registration: JobRegistration | RecurringRegistration | None,
    ) -> float:
        behavior = registration.retry_behavior if registration is not None else self.options.retry.behavior
        initial_delay = (
            registration.retry_initial_delay_seconds
            if registration is not None
            else int(self.options.retry.delay.total_seconds())
        )
        base = max(1, initial_delay)
        if behavior == "fixed":
            retry_seconds = float(base)
        else:
            exp = float(base * (2 ** max(0, attempt - 1)))
            retry_seconds = min(exp, to_seconds(self.options.retry.max_delay))
        retry_seconds = max(0.01, retry_seconds)
        return with_jitter(
            retry_seconds,
            self.options.retry.jitter_enabled,
            self.options.retry.jitter_ratio,
        )

    async def _publish_event(self, event: dict[str, Any]) -> None:
        for sink in self.sinks:
            try:
                await sink.publish(event)
            except Exception as exc:  # noqa: BLE001
                _logger.warning("Event sink publish failed for event '%s': %s", event.get("eventType"), str(exc))
                continue

    def _resolve_handler_arity(self, handler: Any) -> int:
        cache_key = id(handler)
        cached = self._handler_arity_cache.get(cache_key)
        if cached is not None:
            return cached

        signature = inspect.signature(handler)
        positional = [
            p
            for p in signature.parameters.values()
            if p.kind in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(
            p.kind == inspect.Parameter.VAR_POSITIONAL for p in signature.parameters.values()
        )

        max_positional = 999 if has_varargs else len(positional)
        if max_positional >= 3:
            arity = 3
        elif max_positional == 2:
            arity = 2
        elif max_positional == 1:
            arity = 1
        else:
            raise TypeError("Job handler must accept at least one positional argument (payload)")

        self._handler_arity_cache[cache_key] = arity
        return arity


async def _invoke_handler(
    handler: Any,
    arity: int,
    payload: Any,
    context: JobContext,
    stop_event: asyncio.Event,
) -> Any:
    if asyncio.iscoroutinefunction(handler):
        return await _invoke_async_handler(handler, arity, payload, context, stop_event)

    return await asyncio.to_thread(
        _invoke_sync_handler,
        handler,
        arity,
        payload,
        context,
        stop_event,
    )


async def _invoke_async_handler(
    handler: Any,
    arity: int,
    payload: Any,
    context: JobContext,
    stop_event: asyncio.Event,
) -> Any:
    if arity >= 3:
        return await handler(payload, context, stop_event)
    if arity == 2:
        return await handler(payload, context)
    return await handler(payload)


def _invoke_sync_handler(
    handler: Any,
    arity: int,
    payload: Any,
    context: JobContext,
    stop_event: asyncio.Event,
) -> Any:
    if arity >= 3:
        return handler(payload, context, stop_event)
    if arity == 2:
        return handler(payload, context)
    return handler(payload)


class _LeaseKeeper:
    """Renews one attempt's lease and cancels the attempt when the lease can no longer be trusted.

    Two independent mechanisms stop the attempt:
    * a renewal that reports the lease is gone (token mismatch, run no longer leased), and
    * a local deadline on the monotonic clock: ``last confirmed renewal + lease_duration - lease_safety_margin``.
      It is enforced by a ``threading.Timer`` so it still fires when a renewal call hangs or a
      blocking store call holds the event loop.
    """

    def __init__(
        self,
        *,
        store: DurableJobStore,
        options: DurableStackOptions,
        run: JobRun,
        cancellation: LeaseCancellation,
        claim_started_monotonic: float,
        on_lost: Callable[[], None],
    ) -> None:
        self._store = store
        self._options = options
        self._run = run
        self._cancellation = cancellation
        self._on_lost = on_lost
        self._lease_seconds = to_seconds(options.lease_duration)
        self._interval = to_seconds(options.lease_renewal_interval or options.lease_duration / 3)
        self._timeout = to_seconds(options.lease_renewal_timeout or options.lease_duration / 6)
        self._margin = to_seconds(
            options.lease_safety_margin or max(options.lease_duration / 3, options.lease_duration / 4)
        )
        self._deadline = claim_started_monotonic + self._lease_seconds - self._margin
        self._lock = threading.Lock()
        self._timer: threading.Timer | None = None
        self._stopped = False
        self._loop = asyncio.get_running_loop()
        self._renew_task: asyncio.Task[None] | None = None
        self.lost = False
        self.lost_reason: str | None = None
        self.lost_code: LeaseLossReason | None = None

    def start(self) -> None:
        self._arm_timer()
        self._renew_task = asyncio.create_task(self._renew_loop())

    async def stop(self) -> None:
        with self._lock:
            self._stopped = True
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
        if self._renew_task is not None:
            self._renew_task.cancel()
            try:
                await self._renew_task
            except asyncio.CancelledError:
                pass

    def _arm_timer(self) -> None:
        with self._lock:
            if self._stopped or self.lost:
                return
            if self._timer is not None:
                self._timer.cancel()
            delay = max(0.0, self._deadline - time.monotonic())
            timer = threading.Timer(delay, self._on_deadline)
            timer.daemon = True
            self._timer = timer
            timer.start()

    def _on_deadline(self) -> None:
        with self._lock:
            if self._stopped or self.lost:
                return
            if time.monotonic() < self._deadline:
                # A renewal was confirmed after this timer was armed; a newer timer is pending.
                return
        self.mark_lost(
            "deadline_exceeded",
            "no lease renewal was confirmed before the local lease deadline",
        )

    def _confirm(self, call_started_monotonic: float) -> None:
        with self._lock:
            candidate = call_started_monotonic + self._lease_seconds - self._margin
            self._deadline = max(self._deadline, candidate)
        self._arm_timer()

    def mark_lost(self, reason: LeaseLossReason, detail: str) -> None:
        with self._lock:
            if self.lost or self._stopped:
                return
            self.lost = True
            self.lost_reason = f"{reason}: {detail}"
            self.lost_code = reason
            if self._timer is not None and threading.current_thread() is not self._timer:
                self._timer.cancel()
        self._cancellation.cancel(reason, detail)
        run = self._run
        _logger.error(
            "%s run '%s' (job '%s') attempt %d, fencing token %d on worker '%s': %s. "
            "Cancelling this attempt.",
            "Local lease deadline reached for" if reason == "deadline_exceeded" else "Lease lost for",
            run.run_id,
            run.job_name,
            run.attempt,
            run.fencing_token,
            self._options.worker_name,
            detail,
        )
        try:
            self._loop.call_soon_threadsafe(self._on_lost)
        except RuntimeError:
            # Event loop already closed; the cancellation signal is still set for the handler.
            pass

    async def _renew_loop(self) -> None:
        run = self._run
        while not self.lost:
            await asyncio.sleep(self._interval)
            failures = 0
            while not self.lost:
                call_started = time.monotonic()
                try:
                    renewed: bool | None = await asyncio.wait_for(
                        self._store.extend_lease(
                            run_id=run.run_id,
                            worker_name=self._options.worker_name,
                            lease_duration=self._options.lease_duration,
                            now_utc=utc_now(),
                            lease_token=run.lease_token,
                        ),
                        timeout=self._timeout,
                    )
                except TimeoutError:
                    renewed = None
                    _logger.warning(
                        "Lease renewal for run '%s' (job '%s') attempt %d, fencing token %d stalled "
                        "for more than %.3fs (try %d).",
                        run.run_id,
                        run.job_name,
                        run.attempt,
                        run.fencing_token,
                        self._timeout,
                        failures + 1,
                    )
                except Exception as exc:  # noqa: BLE001
                    renewed = None
                    _logger.warning(
                        "Lease renewal for run '%s' (job '%s') attempt %d, fencing token %d failed "
                        "(try %d): %s: %s",
                        run.run_id,
                        run.job_name,
                        run.attempt,
                        run.fencing_token,
                        failures + 1,
                        type(exc).__name__,
                        str(exc),
                    )

                if renewed is True:
                    self._confirm(call_started)
                    if failures:
                        _logger.warning(
                            "Lease renewal for run '%s' attempt %d recovered after %d failed tries.",
                            run.run_id,
                            run.attempt,
                            failures,
                        )
                    break
                if renewed is False:
                    self.mark_lost(
                        "lease_lost",
                        "renewal found the lease held by another attempt or the run no longer leased",
                    )
                    return

                failures += 1
                await asyncio.sleep(self._backoff_seconds(failures))

    def _backoff_seconds(self, failures: int) -> float:
        base = max(0.005, self._interval / 10.0)
        capped = min(self._interval, base * (2 ** max(0, failures - 1)))
        return random.uniform(capped / 2.0, capped)
