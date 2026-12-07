"""Runtime options models and normalization for DurableStack Python."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import timedelta

from .models import RetryBehavior


@dataclass(frozen=True, slots=True)
class RetryOptions:
    """Retry behavior options for failed runs."""

    max_attempts: int = 3
    behavior: RetryBehavior = "fixed"
    delay: timedelta = timedelta(seconds=30)
    max_delay: timedelta = timedelta(minutes=15)
    jitter_enabled: bool = True
    jitter_ratio: float = 0.2


@dataclass(frozen=True, slots=True)
class RecurringOptions:
    """Recurring scheduling options."""

    catch_up_policy: str = "skip_missed"


@dataclass(frozen=True, slots=True)
class EventingOptions:
    """Hosted ingestion/runtime-control transport options."""

    enabled: bool = True
    tenant_id: str | None = None
    client_secret: str | None = None
    ingestion_api_base_url: str = "https://api.durablestack.com"
    ingestion_path: str = "/v1/events/batch"
    ingestion_flush_interval: timedelta = timedelta(seconds=5)
    ingestion_max_batch_size: int = 200
    ingestion_max_retry_attempts: int = 5
    ingestion_max_request_body_bytes: int = 1_000_000
    ingestion_sync_jitter_enabled: bool = True
    ingestion_sync_jitter_ratio: float = 0.2
    service_name: str | None = None
    runtime_control_enabled: bool = True
    runtime_control_sync_path: str = "/v1/runtime/control/sync"
    runtime_control_sync_interval: timedelta = timedelta(seconds=10)
    runtime_control_sync_jitter_enabled: bool = True
    runtime_control_sync_jitter_ratio: float = 0.2
    runtime_control_max_receipt_upload: int = 200
    runtime_control_command_lease_duration: timedelta = timedelta(seconds=30)


@dataclass(frozen=True, slots=True)
class DurableStackOptions:
    """Top-level runtime options."""

    worker_name: str = "durablestack-python"
    poll_interval: timedelta = timedelta(seconds=1)
    poll_jitter_enabled: bool = True
    poll_jitter_ratio: float = 0.2
    lease_duration: timedelta = timedelta(seconds=30)
    lease_renewal_interval: timedelta | None = None
    """How often a running attempt renews its lease. Defaults to ``lease_duration / 3``."""
    lease_renewal_timeout: timedelta | None = None
    """Timeout for one renewal call. Defaults to ``lease_renewal_interval / 2``."""
    lease_safety_margin: timedelta | None = None
    """The attempt is cancelled locally when no renewal has been confirmed by
    ``last confirmed renewal + lease_duration - lease_safety_margin`` (monotonic clock),
    before another worker could reclaim the run. Defaults to
    ``max(lease_renewal_interval, lease_duration / 4)``."""
    max_concurrent_runs: int = 4
    claim_batch_size: int = 8
    shutdown_drain_timeout: timedelta = timedelta(seconds=30)
    retention_enabled: bool = True
    retention_max_age: timedelta = timedelta(days=30)
    retention_sweep_interval: timedelta = timedelta(minutes=5)
    retention_delete_batch_size: int = 100
    retry: RetryOptions = RetryOptions()
    recurring: RecurringOptions = RecurringOptions()
    eventing: EventingOptions = EventingOptions()
    include_error_detail_in_events: bool = False


def normalize_options(options: DurableStackOptions | None) -> DurableStackOptions:
    """Normalize and validate runtime options with parity-safe defaults."""

    value = options or DurableStackOptions()

    if value.max_concurrent_runs <= 0:
        raise ValueError("max_concurrent_runs must be greater than 0")
    if value.claim_batch_size <= 0:
        raise ValueError("claim_batch_size must be greater than 0")
    if value.retry.max_attempts <= 0:
        raise ValueError("retry.max_attempts must be greater than 0")
    if value.poll_interval <= timedelta(0):
        raise ValueError("poll_interval must be greater than 0")
    if value.poll_jitter_ratio < 0:
        raise ValueError("poll_jitter_ratio cannot be negative")
    if value.lease_duration <= timedelta(0):
        raise ValueError("lease_duration must be greater than 0")
    value = _resolve_lease_renewal(value)
    if value.shutdown_drain_timeout < timedelta(0):
        raise ValueError("shutdown_drain_timeout cannot be negative")
    if value.retention_max_age <= timedelta(0):
        raise ValueError("retention_max_age must be greater than 0")
    if value.retention_sweep_interval <= timedelta(0):
        raise ValueError("retention_sweep_interval must be greater than 0")
    if value.retention_delete_batch_size <= 0:
        raise ValueError("retention_delete_batch_size must be greater than 0")
    if value.retry.delay < timedelta(0):
        raise ValueError("retry.delay cannot be negative")
    if value.retry.max_delay <= timedelta(0):
        raise ValueError("retry.max_delay must be greater than 0")
    if value.retry.jitter_ratio < 0:
        raise ValueError("retry.jitter_ratio cannot be negative")
    if value.eventing.ingestion_flush_interval <= timedelta(0):
        raise ValueError("eventing.ingestion_flush_interval must be greater than 0")
    if value.eventing.ingestion_max_batch_size <= 0:
        raise ValueError("eventing.ingestion_max_batch_size must be greater than 0")
    if value.eventing.ingestion_max_retry_attempts <= 0:
        raise ValueError("eventing.ingestion_max_retry_attempts must be greater than 0")
    if value.eventing.ingestion_max_request_body_bytes <= 0:
        raise ValueError("eventing.ingestion_max_request_body_bytes must be greater than 0")
    if value.eventing.ingestion_sync_jitter_ratio < 0:
        raise ValueError("eventing.ingestion_sync_jitter_ratio cannot be negative")
    if value.eventing.runtime_control_sync_interval <= timedelta(0):
        raise ValueError("eventing.runtime_control_sync_interval must be greater than 0")
    if value.eventing.runtime_control_sync_jitter_ratio < 0:
        raise ValueError("eventing.runtime_control_sync_jitter_ratio cannot be negative")
    if value.eventing.runtime_control_max_receipt_upload <= 0:
        raise ValueError("eventing.runtime_control_max_receipt_upload must be greater than 0")
    if value.eventing.runtime_control_command_lease_duration <= timedelta(0):
        raise ValueError("eventing.runtime_control_command_lease_duration must be greater than 0")
    if value.retry.behavior not in {"fixed", "exponential"}:
        raise ValueError("retry.behavior must be 'fixed' or 'exponential'")
    if value.recurring.catch_up_policy not in {"skip_missed", "catch_up"}:
        raise ValueError("recurring.catch_up_policy must be 'skip_missed' or 'catch_up'")

    return replace(value)


def _resolve_lease_renewal(value: DurableStackOptions) -> DurableStackOptions:
    lease = value.lease_duration
    interval = value.lease_renewal_interval if value.lease_renewal_interval is not None else lease / 3
    timeout = value.lease_renewal_timeout if value.lease_renewal_timeout is not None else interval / 2
    margin = value.lease_safety_margin if value.lease_safety_margin is not None else max(interval, lease / 4)

    if interval <= timedelta(0):
        raise ValueError("lease_renewal_interval must be greater than 0")
    if interval >= lease:
        raise ValueError("lease_renewal_interval must be less than lease_duration")
    if timeout <= timedelta(0):
        raise ValueError("lease_renewal_timeout must be greater than 0")
    if timeout > interval:
        raise ValueError("lease_renewal_timeout must not exceed lease_renewal_interval")
    if margin <= timedelta(0):
        raise ValueError("lease_safety_margin must be greater than 0")
    if interval + timeout + margin > lease:
        raise ValueError(
            "lease_renewal_interval + lease_renewal_timeout + lease_safety_margin must not exceed "
            "lease_duration, so a renewal can be retried before the local lease deadline"
        )

    return replace(
        value,
        lease_renewal_interval=interval,
        lease_renewal_timeout=timeout,
        lease_safety_margin=margin,
    )
