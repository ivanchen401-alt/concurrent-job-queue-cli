from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
import threading
from typing import Any

from job_queue.models import Job, JobStatus, TERMINAL_STATES, utc_now


def _to_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat()


def _from_iso(raw: str | None) -> datetime | None:
    if not raw:
        return None
    dt = datetime.fromisoformat(raw)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


class JobStore:
    def __init__(self, db_path: str | Path = "jobs.db") -> None:
        self.db_path = str(db_path)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._init_db()

    def _init_db(self) -> None:
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA busy_timeout=5000;")
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    job_type TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    max_retries INTEGER NOT NULL,
                    backoff_base REAL NOT NULL,
                    backoff_max REAL NOT NULL,
                    run_at TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    last_error TEXT,
                    result_json TEXT
                )
                """
            )
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_jobs_status_run_at ON jobs (status, run_at, created_at);"
            )
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _row_to_job(self, row: sqlite3.Row) -> Job:
        result_raw = row["result_json"]
        result_val = json.loads(result_raw) if result_raw is not None else None
        run_at_dt = _from_iso(row["run_at"]) or utc_now()
        created_at_dt = _from_iso(row["created_at"]) or utc_now()
        updated_at_dt = _from_iso(row["updated_at"]) or utc_now()

        return Job(
            id=row["id"],
            job_type=row["job_type"],
            payload=json.loads(row["payload_json"]),
            status=JobStatus(row["status"]),
            attempts=int(row["attempts"]),
            max_retries=int(row["max_retries"]),
            backoff_base=float(row["backoff_base"]),
            backoff_max=float(row["backoff_max"]),
            run_at=run_at_dt,
            created_at=created_at_dt,
            updated_at=updated_at_dt,
            last_error=row["last_error"],
            result=result_val,
        )

    def enqueue(self, job: Job) -> Job:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO jobs (
                    id, job_type, payload_json, status, attempts, max_retries,
                    backoff_base, backoff_max, run_at, created_at, updated_at,
                    last_error, result_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job.id,
                    job.job_type,
                    json.dumps(job.payload),
                    job.status.value,
                    job.attempts,
                    job.max_retries,
                    job.backoff_base,
                    job.backoff_max,
                    _to_iso(job.run_at),
                    _to_iso(job.created_at),
                    _to_iso(job.updated_at),
                    job.last_error,
                    json.dumps(job.result) if job.result is not None else None,
                ),
            )
            self._conn.commit()
            return job

    def get(self, job_id: str) -> Job | None:
        with self._lock:
            cur = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
            row = cur.fetchone()
            return self._row_to_job(row) if row else None

    def list_jobs(
        self,
        status: JobStatus | None = None,
        limit: int = 100,
    ) -> list[Job]:
        with self._lock:
            if status is not None:
                cur = self._conn.execute(
                    "SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC LIMIT ?",
                    (status.value, limit),
                )
            else:
                cur = self._conn.execute(
                    "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?",
                    (limit,),
                )
            return [self._row_to_job(r) for r in cur.fetchall()]

    def claim_next_job(self, now: datetime | None = None) -> Job | None:
        """Atomically claim the oldest runnable (pending or retrying) job due at or before `now`."""
        check_time = now or utc_now()
        check_iso = _to_iso(check_time)
        now_iso = _to_iso(utc_now())

        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                row = self._conn.execute(
                    """
                    SELECT * FROM jobs
                    WHERE status IN ('pending', 'retrying')
                      AND run_at <= ?
                    ORDER BY run_at ASC, created_at ASC
                    LIMIT 1
                    """,
                    (check_iso,),
                ).fetchone()

                if row is None:
                    self._conn.commit()
                    return None

                job_id = row["id"]
                cur = self._conn.execute(
                    """
                    UPDATE jobs
                    SET status = 'running', updated_at = ?
                    WHERE id = ? AND status IN ('pending', 'retrying')
                    """,
                    (now_iso, job_id),
                )
                if cur.rowcount != 1:
                    self._conn.commit()
                    return None

                updated_row = self._conn.execute(
                    "SELECT * FROM jobs WHERE id = ?", (job_id,)
                ).fetchone()
                self._conn.commit()
                return self._row_to_job(updated_row) if updated_row else None
            except Exception:
                self._conn.rollback()
                raise

    def mark_completed(self, job_id: str, result: Any = None) -> Job | None:
        now_iso = _to_iso(utc_now())
        result_json = json.dumps(result) if result is not None else None
        with self._lock:
            self._conn.execute(
                """
                UPDATE jobs
                SET status = ?, result_json = ?, last_error = NULL, updated_at = ?
                WHERE id = ?
                """,
                (JobStatus.completed.value, result_json, now_iso, job_id),
            )
            self._conn.commit()
            return self.get(job_id)

    def record_failure(
        self, job_id: str, error_message: str, now: datetime | None = None
    ) -> Job | None:
        """Apply retry/backoff rules from `models.py` and persist the updated state."""
        with self._lock:
            job = self.get(job_id)
            if job is None:
                return None

            job.schedule_retry(error_message=error_message, now=now or utc_now())
            self._conn.execute(
                """
                UPDATE jobs
                SET status = ?, attempts = ?, run_at = ?, updated_at = ?, last_error = ?
                WHERE id = ?
                """,
                (
                    job.status.value,
                    job.attempts,
                    _to_iso(job.run_at),
                    _to_iso(job.updated_at),
                    job.last_error,
                    job.id,
                ),
            )
            self._conn.commit()
            return self.get(job_id)

    def cancel_job(self, job_id: str) -> Job | None:
        with self._lock:
            job = self.get(job_id)
            if job is None or job.is_terminal():
                return job

            now_iso = _to_iso(utc_now())
            self._conn.execute(
                """
                UPDATE jobs
                SET status = ?, updated_at = ?
                WHERE id = ?
                """,
                (JobStatus.cancelled.value, now_iso, job_id),
            )
            self._conn.commit()
            return self.get(job_id)

    def retry_job_now(self, job_id: str) -> Job | None:
        """Re-queue a failed or cancelled job immediately (resets attempts to 0)."""
        with self._lock:
            job = self.get(job_id)
            if job is None or job.status not in {JobStatus.failed, JobStatus.cancelled}:
                return job

            now = utc_now()
            now_iso = _to_iso(now)
            self._conn.execute(
                """
                UPDATE jobs
                SET status = ?, attempts = 0, run_at = ?, updated_at = ?, last_error = NULL, result_json = NULL
                WHERE id = ?
                """,
                (JobStatus.pending.value, now_iso, now_iso, job_id),
            )
            self._conn.commit()
            return self.get(job_id)

    def stats(self) -> dict[str, int]:
        counts: dict[str, int] = {s.value: 0 for s in JobStatus}
        counts["total"] = 0
        with self._lock:
            cur = self._conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
            )
            for row in cur.fetchall():
                status_key = row["status"]
                cnt = int(row["cnt"])
                if status_key in counts:
                    counts[status_key] = cnt
                counts["total"] += cnt
        return counts