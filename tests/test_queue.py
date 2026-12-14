from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import threading
import time

from job_queue.cli import main as cli_main
from job_queue.models import Job, JobStatus, compute_backoff_seconds
from job_queue.store import JobStore
from job_queue.worker import WorkerPool


def test_backoff_and_retry_transition() -> None:
    assert compute_backoff_seconds(1, base_delay=2.0, max_delay=10.0) == 2.0
    assert compute_backoff_seconds(2, base_delay=2.0, max_delay=10.0) == 4.0
    assert compute_backoff_seconds(5, base_delay=2.0, max_delay=10.0) == 10.0

    t0 = datetime(2026, 12, 14, 12, 0, 0, tzinfo=timezone.utc)
    job = Job(job_type="flaky", max_retries=2, backoff_base=1.5, created_at=t0, updated_at=t0, run_at=t0)

    assert job.schedule_retry("boom 1", now=t0) is True
    assert job.status == JobStatus.retrying
    assert job.attempts == 1
    assert job.run_at == t0 + timedelta(seconds=1.5)

    assert job.schedule_retry("boom 2", now=t0) is True
    assert job.status == JobStatus.retrying
    assert job.attempts == 2
    assert job.run_at == t0 + timedelta(seconds=3.0)

    # 3rd failure exceeds max_retries=2 -> terminal failed
    assert job.schedule_retry("boom 3", now=t0) is False
    assert job.status == JobStatus.failed
    assert job.attempts == 3
    assert job.is_terminal() is True


def test_store_atomic_claim_and_retry_flow(tmp_path: Path) -> None:
    store = JobStore(tmp_path / "queue.db")
    try:
        future_time = datetime.now(timezone.utc) + timedelta(hours=1)
        j_future = store.enqueue(Job(job_type="delayed", run_at=future_time))
        j_ready = store.enqueue(Job(job_type="ready", payload={"k": "v"}))

        claimed = store.claim_next_job()
        assert claimed is not None
        assert claimed.id == j_ready.id
        assert claimed.status == JobStatus.running

        # Delayed job should not be claimed yet; ready job is already running
        assert store.claim_next_job() is None

        # Simulate failure with retry
        past = datetime.now(timezone.utc) - timedelta(seconds=5)
        failed_once = store.record_failure(j_ready.id, "temp error", now=past)
        assert failed_once is not None
        assert failed_once.status == JobStatus.retrying
        assert failed_once.attempts == 1

        reclaimed = store.claim_next_job()
        assert reclaimed is not None
        assert reclaimed.id == j_ready.id
        assert reclaimed.status == JobStatus.running

        completed = store.mark_completed(j_ready.id, result={"ok": True})
        assert completed is not None
        assert completed.status == JobStatus.completed
        assert completed.result == {"ok": True}
        assert completed.last_error is None

        # Future job remains untouched
        assert store.get(j_future.id).status == JobStatus.pending  # type: ignore[union-attr]
    finally:
        store.close()


def test_concurrent_claim_no_duplicate_execution(tmp_path: Path) -> None:
    store = JobStore(tmp_path / "concurrent.db")
    try:
        job_ids = [store.enqueue(Job(job_type="work", payload={"i": i})).id for i in range(12)]

        def claim_worker() -> str | None:
            job = store.claim_next_job()
            return job.id if job else None

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(lambda _: claim_worker(), range(20)))

        claimed_ids = [jid for jid in results if jid is not None]
        assert len(claimed_ids) == len(job_ids)
        assert len(set(claimed_ids)) == len(job_ids)
        assert set(claimed_ids) == set(job_ids)
    finally:
        store.close()


def test_worker_pool_concurrency_retries_and_graceful_shutdown(tmp_path: Path) -> None:
    store = JobStore(tmp_path / "worker.db")
    active_lock = threading.Lock()
    current_active = 0
    max_observed_active = 0
    fail_counter = 0
    fail_lock = threading.Lock()

    def slow_handler(payload: dict) -> dict:
        nonlocal current_active, max_observed_active
        with active_lock:
            current_active += 1
            max_observed_active = max(max_observed_active, current_active)
        try:
            time.sleep(0.08)
            return {"seen": payload.get("n")}
        finally:
            with active_lock:
                current_active -= 1

    def flaky_handler(payload: dict) -> str:
        nonlocal fail_counter
        with fail_lock:
            fail_counter += 1
            attempt_num = fail_counter
        if attempt_num < 2:
            raise ValueError("transient glitch")
        return "recovered"

    try:
        for i in range(4):
            store.enqueue(Job(job_type="slow", payload={"n": i}, max_retries=0))
        flaky_job = store.enqueue(
            Job(job_type="flaky", max_retries=2, backoff_base=0.01, backoff_max=0.05)
        )

        pool = WorkerPool(store=store, concurrency=3, poll_interval=0.02)
        pool.register("slow", slow_handler)
        pool.register("flaky", flaky_handler)

        worker_thread = threading.Thread(target=pool.run, daemon=True)
        worker_thread.start()

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            stats = store.stats()
            if stats["completed"] == 5 and stats["pending"] == 0 and stats["retrying"] == 0:
                break
            time.sleep(0.02)

        pool.stop()
        worker_thread.join(timeout=3.0)
        assert not worker_thread.is_alive()

        assert max_observed_active >= 2
        assert max_observed_active <= 3
        refreshed_flaky = store.get(flaky_job.id)
        assert refreshed_flaky is not None
        assert refreshed_flaky.status == JobStatus.completed
        assert refreshed_flaky.result == "recovered"
        assert refreshed_flaky.attempts == 1
    finally:
        store.close()


def test_cli_enqueue_run_status_and_retry(tmp_path: Path, capsys) -> None:
    db_file = tmp_path / "cli.db"

    rc = cli_main(["--db", str(db_file), "enqueue", "echo", "--payload", '{"msg":"hi"}'])
    assert rc == 0
    enqueued = json.loads(capsys.readouterr().out.strip())
    job_id = enqueued["id"]
    assert enqueued["status"] == "pending"

    rc = cli_main(["--db", str(db_file), "worker", "--until-idle", "--concurrency", "2", "--poll-interval", "0.02", "--max-polls", "5"])
    assert rc == 0
    capsys.readouterr()

    rc = cli_main(["--db", str(db_file), "status", job_id])
    assert rc == 0
    details = json.loads(capsys.readouterr().out)
    assert details["status"] == "completed"
    assert details["result"] == {"echoed": {"msg": "hi"}}


def test_cli_failure_exhaustion_manual_retry_and_cancel(tmp_path: Path, capsys) -> None:
    db_file = tmp_path / "cli_edges.db"

    # Enqueue a job with max_retries=0 so it fails immediately
    rc = cli_main(["--db", str(db_file), "enqueue", "fail", "--max-retries", "0", "--payload", '{"message":"bad input"}'])
    assert rc == 0
    fail_id = json.loads(capsys.readouterr().out.strip())["id"]

    # Enqueue a delayed job and cancel it before it runs
    rc = cli_main(["--db", str(db_file), "enqueue", "echo", "--delay", "3600"])
    assert rc == 0
    delayed_id = json.loads(capsys.readouterr().out.strip())["id"]

    rc = cli_main(["--db", str(db_file), "cancel", delayed_id])
    assert rc == 0
    cancelled = json.loads(capsys.readouterr().out.strip())
    assert cancelled["status"] == "cancelled"

    # Run worker until idle -> fail_id should end up in failed state
    rc = cli_main(["--db", str(db_file), "worker", "--until-idle", "--poll-interval", "0.02", "--max-polls", "3"])
    assert rc == 0
    capsys.readouterr()

    rc = cli_main(["--db", str(db_file), "status", fail_id])
    assert rc == 0
    failed_details = json.loads(capsys.readouterr().out)
    assert failed_details["status"] == "failed"
    assert "RuntimeError: bad input" in failed_details["last_error"]

    # Manually re-queue failed job via CLI `retry`
    rc = cli_main(["--db", str(db_file), "retry", fail_id])
    assert rc == 0
    retried = json.loads(capsys.readouterr().out.strip())
    assert retried["status"] == "pending"
    assert retried["attempts"] == 0

    # List filtered by pending should show fail_id
    rc = cli_main(["--db", str(db_file), "list", "--status", "pending"])
    assert rc == 0
    pending_list = json.loads(capsys.readouterr().out)
    assert [item["id"] for item in pending_list] == [fail_id]

    # Invalid JSON payload returns exit code 2
    rc = cli_main(["--db", str(db_file), "enqueue", "echo", "--payload", "not-json"])
    assert rc == 2
    capsys.readouterr()