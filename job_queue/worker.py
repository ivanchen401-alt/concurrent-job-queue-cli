from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
import signal
import threading
import time
from typing import Any, Callable

from job_queue.models import Job
from job_queue.store import JobStore

JobHandler = Callable[[dict[str, Any]], Any]


class WorkerPool:
    def __init__(
        self,
        store: JobStore,
        concurrency: int = 4,
        poll_interval: float = 0.25,
        handler_timeout: float | None = None,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if poll_interval <= 0:
            raise ValueError("poll_interval must be greater than 0")

        self.store = store
        self.concurrency = concurrency
        self.poll_interval = poll_interval
        self.handler_timeout = handler_timeout
        self._handlers: dict[str, JobHandler] = {}
        self._stop_event = threading.Event()
        self._in_flight_lock = threading.Lock()
        self._in_flight: set[Future[Any]] = set()
        self._executor: ThreadPoolExecutor | None = None
        self._original_sigint: Any = None
        self._original_sigterm: Any = None

    def register(self, job_type: str, handler: JobHandler) -> None:
        self._handlers[job_type] = handler

    def unregister(self, job_type: str) -> None:
        self._handlers.pop(job_type, None)

    def _run_job(self, job: Job) -> None:
        handler = self._handlers.get(job.job_type)
        if handler is None:
            self.store.record_failure(
                job.id, f"No handler registered for job_type '{job.job_type}'"
            )
            return

        try:
            if self.handler_timeout is not None:
                with ThreadPoolExecutor(max_workers=1) as timeout_pool:
                    fut = timeout_pool.submit(handler, dict(job.payload))
                    result = fut.result(timeout=self.handler_timeout)
            else:
                result = handler(dict(job.payload))
        except Exception as exc:
            self.store.record_failure(job.id, f"{type(exc).__name__}: {exc}")
            return

        self.store.mark_completed(job.id, result=result)

    def _on_future_done(self, fut: Future[Any]) -> None:
        with self._in_flight_lock:
            self._in_flight.discard(fut)
        # Retrieve exception if any so it is never left unexamined
        fut.exception()

    def _install_signal_handlers(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return

        def _handle_signal(signum: int, _frame: Any) -> None:
            self._stop_event.set()

        try:
            self._original_sigint = signal.getsignal(signal.SIGINT)
            self._original_sigterm = signal.getsignal(signal.SIGTERM)
            signal.signal(signal.SIGINT, _handle_signal)
            signal.signal(signal.SIGTERM, _handle_signal)
        except ValueError:
            # Ignore if signals cannot be registered in this runtime context
            pass

    def _restore_signal_handlers(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            return
        try:
            if self._original_sigint is not None:
                signal.signal(signal.SIGINT, self._original_sigint)
            if self._original_sigterm is not None:
                signal.signal(signal.SIGTERM, self._original_sigterm)
        except ValueError:
            pass

    def stop(self) -> None:
        """Signal the worker loop to stop claiming new jobs and drain active ones."""
        self._stop_event.set()

    @property
    def active_jobs(self) -> int:
        with self._in_flight_lock:
            return len(self._in_flight)

    def run_once(self) -> bool:
        """Claim and submit at most one runnable job. Returns True if a job was claimed."""
        job = self.store.claim_next_job()
        if job is None or self._executor is None:
            return False

        fut = self._executor.submit(self._run_job, job)
        with self._in_flight_lock:
            self._in_flight.add(fut)
        fut.add_done_callback(self._on_future_done)
        return True

    def run_until_idle(self, max_polls: int = 50) -> int:
        """Helper to drain runnable jobs in tests or short batch runs."""
        processed = 0
        self._executor = ThreadPoolExecutor(max_workers=self.concurrency)
        try:
            polls = 0
            while polls < max_polls:
                claimed = self.run_once()
                if claimed:
                    processed += 1
                    polls = 0
                else:
                    with self._in_flight_lock:
                        in_flight_list = list(self._in_flight)
                    if not in_flight_list:
                        polls += 1
                        time.sleep(min(self.poll_interval, 0.05))
                    else:
                        time.sleep(0.02)

            with self._in_flight_lock:
                remaining = list(self._in_flight)
            for fut in remaining:
                fut.result()
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)
                self._executor = None
        return processed

    def run(self) -> None:
        """Run the worker pool until `stop()` is called or SIGINT/SIGTERM is received."""
        self._stop_event.clear()
        self._install_signal_handlers()
        self._executor = ThreadPoolExecutor(max_workers=self.concurrency)

        try:
            while not self._stop_event.is_set():
                if self.active_jobs >= self.concurrency:
                    self._stop_event.wait(timeout=min(self.poll_interval, 0.1))
                    continue

                claimed = self.run_once()
                if not claimed:
                    self._stop_event.wait(timeout=self.poll_interval)

            # Graceful shutdown: wait for all in-flight jobs to finish
            while True:
                with self._in_flight_lock:
                    remaining = list(self._in_flight)
                if not remaining:
                    break
                for fut in remaining:
                    fut.result(timeout=1.0)
        finally:
            if self._executor is not None:
                self._executor.shutdown(wait=True)
                self._executor = None
            self._restore_signal_handlers()