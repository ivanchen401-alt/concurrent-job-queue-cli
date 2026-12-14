from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import sys
import time
from typing import Any

from job_queue.models import Job, JobStatus
from job_queue.store import JobStore
from job_queue.worker import WorkerPool


def _parse_payload(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("Payload JSON must be an object/dictionary")
    return data


def _parse_delay_until(delay_seconds: float | None, run_at_iso: str | None) -> datetime | None:
    now = datetime.now(timezone.utc)
    if delay_seconds is not None:
        if delay_seconds < 0:
            raise ValueError("delay must be non-negative")
        return datetime.fromtimestamp(now.timestamp() + delay_seconds, tz=timezone.utc)
    if run_at_iso:
        dt = datetime.fromisoformat(run_at_iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    return None


def _default_echo_handler(payload: dict[str, Any]) -> dict[str, Any]:
    return {"echoed": payload}


def _default_sleep_handler(payload: dict[str, Any]) -> dict[str, Any]:
    seconds = float(payload.get("seconds", 0.5))
    time.sleep(max(0.0, seconds))
    return {"slept": seconds}


def _default_fail_handler(payload: dict[str, Any]) -> None:
    message = str(payload.get("message", "intentional test failure"))
    raise RuntimeError(message)


def cmd_enqueue(args: argparse.Namespace, store: JobStore) -> int:
    payload = _parse_payload(args.payload)
    run_at = _parse_delay_until(args.delay, args.run_at)

    job_kwargs: dict[str, Any] = {
        "job_type": args.job_type,
        "payload": payload,
        "max_retries": args.max_retries,
        "backoff_base": args.backoff_base,
        "backoff_max": args.backoff_max,
    }
    if run_at is not None:
        job_kwargs["run_at"] = run_at

    job = Job(**job_kwargs)
    store.enqueue(job)
    print(json.dumps({"id": job.id, "job_type": job.job_type, "status": job.status.value, "run_at": job.run_at.isoformat()}))
    return 0


def cmd_status(args: argparse.Namespace, store: JobStore) -> int:
    if args.job_id:
        job = store.get(args.job_id)
        if job is None:
            print(f"Job not found: {args.job_id}", file=sys.stderr)
            return 1
        print(
            json.dumps(
                {
                    "id": job.id,
                    "job_type": job.job_type,
                    "status": job.status.value,
                    "attempts": job.attempts,
                    "max_retries": job.max_retries,
                    "run_at": job.run_at.isoformat(),
                    "last_error": job.last_error,
                    "result": job.result,
                },
                indent=2,
            )
        )
        return 0

    print(json.dumps(store.stats(), indent=2))
    return 0


def cmd_list(args: argparse.Namespace, store: JobStore) -> int:
    status_filter = JobStatus(args.status) if args.status else None
    jobs = store.list_jobs(status=status_filter, limit=args.limit)
    rows = [
        {
            "id": j.id,
            "job_type": j.job_type,
            "status": j.status.value,
            "attempts": j.attempts,
            "max_retries": j.max_retries,
            "run_at": j.run_at.isoformat(),
            "last_error": j.last_error,
        }
        for j in jobs
    ]
    print(json.dumps(rows, indent=2))
    return 0


def cmd_retry(args: argparse.Namespace, store: JobStore) -> int:
    job = store.retry_job_now(args.job_id)
    if job is None:
        print(f"Job not found or not in failed/cancelled state: {args.job_id}", file=sys.stderr)
        return 1
    print(json.dumps({"id": job.id, "status": job.status.value, "attempts": job.attempts}))
    return 0


def cmd_cancel(args: argparse.Namespace, store: JobStore) -> int:
    job = store.cancel_job(args.job_id)
    if job is None:
        print(f"Job not found: {args.job_id}", file=sys.stderr)
        return 1
    print(json.dumps({"id": job.id, "status": job.status.value}))
    return 0


def cmd_worker(args: argparse.Namespace, store: JobStore) -> int:
    pool = WorkerPool(
        store=store,
        concurrency=args.concurrency,
        poll_interval=args.poll_interval,
        handler_timeout=args.timeout,
    )
    pool.register("echo", _default_echo_handler)
    pool.register("sleep", _default_sleep_handler)
    pool.register("fail", _default_fail_handler)

    if args.until_idle:
        count = pool.run_until_idle(max_polls=args.max_polls)
        print(f"Processed {count} job claim(s); queue stats: {store.stats()}")
    else:
        print(f"Starting worker pool (concurrency={args.concurrency}, db={args.db}). Press Ctrl+C to stop.")
        pool.run()
        print(f"Worker pool stopped cleanly. Queue stats: {store.stats()}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="job-queue", description="Concurrent Background Job Queue & CLI Worker")
    parser.add_argument("--db", default="jobs.db", help="Path to SQLite queue database (default: jobs.db)")

    subparsers = parser.add_subparsers(dest="command", required=True)

    p_enqueue = subparsers.add_parser("enqueue", help="Enqueue a new background job")
    p_enqueue.add_argument("job_type", help="Registered job handler type (e.g., echo, sleep, fail)")
    p_enqueue.add_argument("--payload", default="{}", help="JSON object payload (default: '{}')")
    p_enqueue.add_argument("--max-retries", type=int, default=3, help="Max retry attempts (default: 3)")
    p_enqueue.add_argument("--backoff-base", type=float, default=1.0, help="Base backoff seconds (default: 1.0)")
    p_enqueue.add_argument("--backoff-max", type=float, default=60.0, help="Max backoff seconds (default: 60.0)")
    p_enqueue.add_argument("--delay", type=float, default=None, help="Delay in seconds before job becomes runnable")
    p_enqueue.add_argument("--run-at", default=None, help="ISO-8601 timestamp when job becomes runnable")
    p_enqueue.set_defaults(func=cmd_enqueue)

    p_status = subparsers.add_parser("status", help="Show queue counts or details for a single job")
    p_status.add_argument("job_id", nargs="?", default=None, help="Optional job ID")
    p_status.set_defaults(func=cmd_status)

    p_list = subparsers.add_parser("list", help="List jobs in the queue")
    p_list.add_argument("--status", choices=[s.value for s in JobStatus], default=None, help="Filter by status")
    p_list.add_argument("--limit", type=int, default=50, help="Maximum jobs to display (default: 50)")
    p_list.set_defaults(func=cmd_list)

    p_retry = subparsers.add_parser("retry", help="Re-queue a failed or cancelled job immediately")
    p_retry.add_argument("job_id", help="Job ID to retry")
    p_retry.set_defaults(func=cmd_retry)

    p_cancel = subparsers.add_parser("cancel", help="Cancel a non-terminal job")
    p_cancel.add_argument("job_id", help="Job ID to cancel")
    p_cancel.set_defaults(func=cmd_cancel)

    p_worker = subparsers.add_parser("worker", help="Run the concurrent worker pool")
    p_worker.add_argument("--concurrency", type=int, default=4, help="Number of worker threads (default: 4)")
    p_worker.add_argument("--poll-interval", type=float, default=0.25, help="Poll sleep interval in seconds")
    p_worker.add_argument("--timeout", type=float, default=None, help="Optional per-job timeout in seconds")
    p_worker.add_argument("--until-idle", action="store_true", help="Drain runnable jobs and exit")
    p_worker.add_argument("--max-polls", type=int, default=20, help="Idle poll cycles before exit with --until-idle")
    p_worker.set_defaults(func=cmd_worker)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    store = JobStore(db_path=args.db)
    try:
        return args.func(args, store)
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"Input error: {exc}", file=sys.stderr)
        return 2
    finally:
        store.close()


if __name__ == "__main__":
    raise SystemExit(main())