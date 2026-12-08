"""Core data models for DurableStack Python runtime contracts."""

from __future__ import annotations

import threading
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal, TypeAlias

RetryBehavior: TypeAlias = Literal["fixed", "exponential"]
RuntimeCommandType: TypeAlias = Literal[
    "set_schedule_enabled",
    "run_schedule_now",
    "update_schedule_cron",
]
RuntimeCommandReceiptStatus: TypeAlias = Literal["leased", "acknowledged", "succeeded", "failed"]

JsonPrimitive: TypeAlias = str | int | float | bool | None
JsonValue: TypeAlias = JsonPrimitive | dict[str, "JsonValue"] | list["JsonValue"]
HandlerCallable: TypeAlias = Callable[..., object]


@dataclass(frozen=True, slots=True)
class JobRun:
    """Represents one durable job run record."""

    run_id: str
    job_name: str
    status: str
    created_by: str | None
    payload_json: str | None
    attempt: int
    max_attempts: int
    created_at_utc: datetime
    due_at_utc: datetime
    leased_by: str | None
    lease_expires_at_utc: datetime | None
    started_at_utc: datetime | None
    completed_at_utc: datetime | None
    last_error: str | None
    schedule_slot_utc: datetime | None
    lease_token: str | None = None
    """Random token issued by the claim that created the current lease. A new value is issued on every claim."""
    fencing_token: int = 0
    """Per-run counter incremented atomically on every claim. Higher values belong to later attempts."""
    reclaimed: bool = False
    """True when this claim took over a lease that had expired while the run was still leased."""


@dataclass(frozen=True, slots=True)
class ScheduledJobDefinition:
    """Recurring schedule definition."""

    job_name: str
    cron_expression: str
    time_zone: str
    enabled: bool
    next_run_at_utc: datetime | None
    allow_concurrent_runs: bool = False


@dataclass(frozen=True, slots=True)
class EnqueueResult:
    """Result returned by enqueue/schedule operations."""

    run_id: str


LeaseLossReason: TypeAlias = Literal["lease_lost", "deadline_exceeded"]
"""``lease_lost``: a renewal found the lease held by a newer attempt or the run no longer leased.
``deadline_exceeded``: no renewal was confirmed before the local lease deadline."""


class DurableStackLeaseLostError(RuntimeError):
    """This attempt no longer owns its lease and must stop."""

    def __init__(
        self,
        run_id: str,
        attempt: int,
        fencing_token: int,
        reason: LeaseLossReason,
        detail: str | None = None,
    ) -> None:
        super().__init__(
            f"Run '{run_id}' attempt {attempt} (fencing token {fencing_token}) lost its lease "
            f"({reason}){': ' + detail if detail else ''}"
        )
        self.run_id = run_id
        self.attempt = attempt
        self.fencing_token = fencing_token
        self.reason: LeaseLossReason = reason
        self.detail = detail


class LeaseCancellation:
    """Thread-safe signal that tells a running attempt to stop because it lost its lease.

    It is set when a renewal finds the lease gone (``reason == "lease_lost"``) or when the worker
    could not confirm a renewal before its local lease deadline (``reason == "deadline_exceeded"``).
    Async handlers are also cancelled with ``asyncio.CancelledError``; sync handlers run in a worker
    thread and must check this signal themselves.
    """

    __slots__ = ("_attempt", "_detail", "_event", "_fencing_token", "_lock", "_reason", "_run_id")

    def __init__(self, run_id: str = "", attempt: int = 0, fencing_token: int = 0) -> None:
        self._event = threading.Event()
        self._reason: LeaseLossReason | None = None
        self._detail: str | None = None
        self._lock = threading.Lock()
        self._run_id = run_id
        self._attempt = attempt
        self._fencing_token = fencing_token

    @property
    def is_cancelled(self) -> bool:
        return self._event.is_set()

    @property
    def reason(self) -> LeaseLossReason | None:
        return self._reason

    @property
    def detail(self) -> str | None:
        return self._detail

    @property
    def error(self) -> DurableStackLeaseLostError | None:
        if self._reason is None:
            return None
        return DurableStackLeaseLostError(
            self._run_id, self._attempt, self._fencing_token, self._reason, self._detail
        )

    def wait(self, timeout: float | None = None) -> bool:
        """Block the calling thread until cancelled or ``timeout`` elapses. Returns ``is_cancelled``."""

        return self._event.wait(timeout)

    def raise_if_cancelled(self) -> None:
        error = self.error
        if error is not None:
            raise error

    def cancel(self, reason: LeaseLossReason, detail: str | None = None) -> bool:
        """Set the signal. Returns True only for the first call; later calls are ignored."""

        with self._lock:
            if self._event.is_set():
                return False
            self._reason = reason
            self._detail = detail
            self._event.set()
            return True


@dataclass(frozen=True, slots=True)
class JobContext:
    """Execution context passed to a job handler.

    ``lease_token`` and ``fencing_token`` identify this attempt's lease. Every claim (first run,
    retry, or reclaim after an expired lease) issues a new ``lease_token`` and a higher
    ``fencing_token``, so side effects can be fenced: store the fencing token with each external
    write and reject writes that carry a lower value than one already recorded.
    """

    run_id: str
    job_name: str
    attempt: int
    max_attempts: int
    payload: JsonValue
    lease_token: str | None = None
    fencing_token: int = 0
    cancellation: LeaseCancellation = field(default_factory=LeaseCancellation)


@dataclass(frozen=True, slots=True)
class RecurringJobState:
    """Persisted recurring schedule state used for materialization."""

    job_name: str
    cron_expression: str
    time_zone: str
    enabled: bool
    allow_concurrent_runs: bool
    max_attempts: int
    next_run_at_utc: datetime


@dataclass(frozen=True, slots=True)
class JobRegistration:
    """Registered one-off job metadata and handler."""

    name: str
    handler: HandlerCallable
    max_attempts: int
    retry_behavior: RetryBehavior
    retry_initial_delay_seconds: int


@dataclass(frozen=True, slots=True)
class RecurringRegistration:
    """Registered recurring metadata and handler."""

    name: str
    handler: HandlerCallable
    cron_expression: str
    time_zone: str
    enabled: bool
    allow_concurrent_runs: bool
    max_attempts: int
    retry_behavior: RetryBehavior
    retry_initial_delay_seconds: int


@dataclass(frozen=True, slots=True)
class RuntimeCommandEnvelope:
    """Runtime-control command envelope."""

    command_id: str
    command_type: RuntimeCommandType
    payload_json: str
    issued_at_utc: datetime
    expires_at_utc: datetime | None


@dataclass(frozen=True, slots=True)
class RuntimeCommandReceipt:
    """Runtime-control command receipt persisted locally."""

    command_id: str
    status: RuntimeCommandReceiptStatus
    recorded_at_utc: datetime
    completed_at_utc: datetime | None
    run_id: str | None
    error_code: str | None
    error_message: str | None
    uploaded_at_utc: datetime | None
    lease_owner: str | None
    lease_until_utc: datetime | None
