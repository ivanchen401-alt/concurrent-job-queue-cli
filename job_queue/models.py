from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any
import uuid


class JobStatus(str, Enum):
    pending = "pending"
    running = "running"
    retrying = "retrying"
    completed = "completed"
    failed = "failed"
    cancelled = "cancelled"


TERMINAL_STATES: set[JobStatus] = {
    JobStatus.completed,
    JobStatus.failed,
    JobStatus.cancelled,
}


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def compute_backoff_seconds(
    attempt: int,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    multiplier: float = 2.0,
) -> float:
    """Return exponential backoff delay in seconds for a 1-based attempt number."""
    if attempt < 1:
        attempt = 1
    delay = base_delay * (multiplier ** (attempt - 1))
    return min(delay, max_delay)


@dataclass
class Job:
    job_type: str
    payload: dict[str, Any] = field(default_factory=dict)
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    status: JobStatus = JobStatus.pending
    attempts: int = 0
    max_retries: int = 3
    backoff_base: float = 1.0
    backoff_max: float = 60.0
    run_at: datetime = field(default_factory=utc_now)
    created_at: datetime = field(default_factory=utc_now)
    updated_at: datetime = field(default_factory=utc_now)
    last_error: str | None = None
    result: Any = None

    def is_terminal(self) -> bool:
        return self.status in TERMINAL_STATES

    def schedule_retry(self, error_message: str, now: datetime | None = None) -> bool:
        """Move job to retrying with backoff if retries remain; otherwise mark failed."""
        current_time = now or utc_now()
        self.attempts += 1
        self.last_error = error_message
        self.updated_at = current_time

        if self.attempts <= self.max_retries:
            delay = compute_backoff_seconds(
                attempt=self.attempts,
                base_delay=self.backoff_base,
                max_delay=self.backoff_max,
            )
            self.status = JobStatus.retrying
            self.run_at = datetime.fromtimestamp(
                current_time.timestamp() + delay, tz=timezone.utc
            )
            return True

        self.status = JobStatus.failed
        return False