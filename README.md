# JobPulse

[![CI](https://github.com/JohnyKid123/JobPulse/actions/workflows/ci.yml/badge.svg)](https://github.com/JohnyKid123/JobPulse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Async distributed **cron and DAG task orchestrator** in Python 3.12 / FastAPI. JobPulse registers multi-step workflows, schedules them with 5-field cron, executes tasks with retry backoff, and recovers work when a worker dies mid-lease.

## Features

- DAG workflow definitions with Kahn topological sort and explicit cycle-path reporting
- Ready-node scheduling: a task runs only after every `depends_on` parent succeeds
- Upstream failure propagation (`Skipped`) and run-level `Failed` / `Succeeded` / `Canceled`
- 5-field cron parser and next-run calculator with an injectable clock
- Retry budgets with exponential backoff and jitter
- Worker leases, heartbeats, and a crash-recovery sweeper for expired `Running` tasks
- Global and per-workflow concurrency limits
- Structured attempt audit logs
- `/health` plus `/metrics` in JSON and Prometheus text format
- SQLite for local/dev and PostgreSQL via Docker Compose

## Architecture

```mermaid
flowchart LR
    Client[API client] --> API[FastAPI]
    API --> DB[(PostgreSQL / SQLite)]
    API --> Runtime[Orchestrator runtime]
    Runtime --> Scheduler[Cron tick + lease sweeper]
    Runtime --> Worker[Lease worker]
    Worker --> Handlers[http_webhook / echo / python_callable]
    Scheduler --> DB
    Worker --> DB
```

```mermaid
flowchart TD
    A[extract] --> B[transform_users]
    A --> C[transform_orders]
    B --> D[load]
    C --> D
```

A diamond DAG such as `A -> [B, C] -> D` becomes runnable in waves: `A`, then `B` and `C` together, then `D`.

## Design trade-offs

**Lease-based crash recovery.** A worker claims a task by writing `worker_id` and `lease_expires_at`. Heartbeats extend the lease while the handler runs. If the process dies, the sweeper requeues any `Running` task whose lease has expired. This prefers at-least-once execution over exactly-once: a handler that finished after the lease expired may run again, so handlers should be idempotent.

**Topological scheduling.** The orchestrator never executes a node until Kahn-ready. Cycle detection happens at registration time, so the runtime does not discover deadlocks on the hot path.

**Idempotent cron ticks.** Each workflow stores `next_run_at`. A tick fires a due workflow once, then advances `next_run_at` with `next_after(now)`. A second tick in the same window does not launch a duplicate run. Missed windows collapse to a single catch-up fire rather than replaying every skipped minute.

**SQLite vs PostgreSQL.** Tests and local runs default to `aiosqlite`. Compose uses `asyncpg`. Claiming is transactional and capacity-checked; PostgreSQL deployments can later add `SKIP LOCKED` without changing the API.

## Quickstart

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
uvicorn jobpulse.main:app --reload --port 8000
```

Register a diamond workflow, trigger it, and inspect the run:

```bash
curl -s -X POST http://127.0.0.1:8000/api/v1/workflows \
  -H 'content-type: application/json' \
  -d '{
    "name": "diamond",
    "max_concurrency": 4,
    "tasks": [
      {"task_key": "A", "handler": "echo", "params": {"message": "A"}, "depends_on": []},
      {"task_key": "B", "handler": "echo", "params": {"message": "B"}, "depends_on": ["A"]},
      {"task_key": "C", "handler": "echo", "params": {"message": "C"}, "depends_on": ["A"]},
      {"task_key": "D", "handler": "echo", "params": {"message": "D"}, "depends_on": ["B", "C"]}
    ]
  }'
```

Copy the returned workflow `id`, then:

```bash
curl -s -X POST http://127.0.0.1:8000/api/v1/workflows/<workflow_id>/trigger
curl -s http://127.0.0.1:8000/api/v1/runs/<run_id>
curl -s http://127.0.0.1:8000/health
curl -s http://127.0.0.1:8000/metrics
curl -s 'http://127.0.0.1:8000/metrics?format=prometheus'
```

The background loop polls, fires due cron, reclaims expired leases, and executes ready tasks. `POST /api/v1/scheduler/tick` runs the same scheduler evaluation on demand.

### Docker Compose

```bash
docker compose up --build
```

The API listens on [http://127.0.0.1:8000](http://127.0.0.1:8000) and talks to PostgreSQL.

## API

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/api/v1/workflows` | Register a DAG workflow |
| `GET` | `/api/v1/workflows` | List workflows |
| `GET` | `/api/v1/workflows/{id}` | Fetch one workflow |
| `DELETE` | `/api/v1/workflows/{id}` | Delete a workflow |
| `POST` | `/api/v1/workflows/{id}/trigger` | Manually start a run |
| `GET` | `/api/v1/runs` | List runs |
| `GET` | `/api/v1/runs/{run_id}` | Run status and per-task state |
| `POST` | `/api/v1/runs/{run_id}/cancel` | Cancel a pending or running run |
| `GET` | `/api/v1/runs/{run_id}/logs` | Attempt audit logs |
| `POST` | `/api/v1/scheduler/tick` | Evaluate cron and reclaim expired leases |
| `GET` | `/health` | Liveness and database check |
| `GET` | `/metrics` | JSON metrics, or Prometheus text with `Accept: text/plain` / `?format=prometheus` |

Cyclic graphs and unknown `depends_on` keys are rejected with RFC 7807 `422` responses.

## Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `DATABASE_URL` | `sqlite+aiosqlite:///./jobpulse.db` | Async SQLAlchemy URL |
| `LEASE_SECONDS` | `30` | Worker lease TTL |
| `POLL_INTERVAL_SECONDS` | `1` | Background loop interval |
| `MAX_CONCURRENT_TASKS` | `8` | Global in-flight task cap |
| `ENABLE_BACKGROUND_LOOPS` | `true` | Disable for deterministic tests |

## Tests and quality gates

```bash
ruff check .
mypy src
pytest -v
```

Unit tests cover topological order, cycle paths, diamond readiness, skip propagation, cron next-run calculation, and backoff bounds. Integration tests drive the FastAPI app through `httpx.AsyncClient` and SQLite.

## License

MIT. See [LICENSE](LICENSE).
