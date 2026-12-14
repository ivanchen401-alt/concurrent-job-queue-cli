A lightweight, SQLite-backed concurrent background job queue and CLI worker implemented in Python using only the standard library (`sqlite3`, `concurrent.futures`, `threading`, `argparse`, `signal`) and `pytest` for automated testing.

## Features

- **Durable SQLite Persistence (`job_queue/store.py`):** Stores jobs in SQLite (WAL mode) with atomic `BEGIN IMMEDIATE` job claiming so concurrent workers never double-claim the same job.
- **Lifecycle & Exponential Backoff (`job_queue/models.py`):** Supports `pending`, `running`, `retrying`, `completed`, `failed`, and `cancelled` states with configurable `max_retries`, `backoff_base`, `backoff_max`, and delayed `run_at` scheduling.
- **Concurrent Worker Pool (`job_queue/worker.py`):** Bounded `ThreadPoolExecutor` concurrency control, pluggable job handlers, optional per-job timeouts (stops waiting on the future when exceeded), and graceful shutdown on `SIGINT` / `SIGTERM` or `pool.stop()` that drains in-flight jobs before exiting.
- **CLI Interface (`job_queue/cli.py`):** Enqueue jobs, inspect queue/job status, list jobs by status, cancel pending/retrying jobs, manually re-queue failed/cancelled jobs, and run workers continuously or `--until-idle`.

## Quickstart

```bash
# Enqueue jobs
python3 -m job_queue.cli enqueue echo --payload '{"hello": "world"}'
python3 -m job_queue.cli enqueue sleep --payload '{"seconds": 1.0}'

# Check overall queue stats
python3 -m job_queue.cli status

# Run a concurrent worker pool until all runnable jobs complete
python3 -m job_queue.cli worker --concurrency 4 --until-idle

# List completed jobs
python3 -m job_queue.cli list --status completed