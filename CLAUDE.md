# durable-agent-engine

A durable execution engine for AI agent workflows, in Python + Postgres. Multi-step
workflows (LLM calls, tool calls, side effects) survive crashes: every finished step is
checkpointed in Postgres, and a crashed run resumes from its last finished step on another
worker. Nothing is lost and no side effect happens twice.

This is a learning project. The owner must understand every line, so simple and explicit
beats clever.

## Project rules

- Work one session at a time (see `PROGRESS.md`). Do only the current session. Do not start the next one.
- Raw SQL through psycopg 3. No ORM. No Temporal, Celery, or any other task queue.
- Do not add a dependency without asking. Allowed: psycopg, FastAPI + uvicorn (S6), httpx2 for FastAPI's TestClient (dev), the Gemini SDK (S7). Nothing else.
- Schema changes only through a new numbered file in `migrations/` (`002_...sql`). Never edit a migration that has been applied. Exception: `bench/` creates its own `bench_*` scratch tables.
- Connections are autocommit (`durable_engine.db.connect()`). Any group of statements that must succeed or fail together goes in `with conn.transaction():`.
- Every `UPDATE workflow_runs` sets `updated_at = now()`. There is no trigger.
- Time for leases, heartbeats and timers comes from the database (`now()`), never from the worker's clock.
- Tests never call the real Gemini API: `tests/conftest.py` removes `GEMINI_API_KEY` for every test, and tests replace `examples.research_agent.llm` with a fake. `FAKE_LLM=1` is the built-in fake for demos and Docker.
- Comment the *why*, not the what.
- Every session ends with: `docs/learning/SN.md` (plain-English explanation for a beginner), ruff clean, pytest green, `PROGRESS.md` updated, commit, push.

## Engine rules (the design every session must keep)

- A workflow is a Python function marked `@workflow`. It calls `ctx.step("key", fn)` for every piece of work.
- A finished step is checkpointed in `step_results` (primary key `(run_id, step_key)`). On replay, `ctx.step` returns the stored output and does not call `fn` again.
- **Determinism rule:** the code of a workflow *between* steps must be deterministic. Given the same input and the same step outputs, it must call the same steps with the same keys in the same order. Anything that can differ between runs (time, random numbers, uuids, network, file reads, LLM calls, environment variables) must happen *inside* a step, so its result is recorded once and replayed after that.
- Step keys must be unique within a run. A step key in a loop includes the loop index (`f"fetch-{i}"`).
- Step outputs must be JSON-serializable: they are stored as `jsonb`. `ctx.step` returns the value as stored (JSON round trip) on the first run too, so first run and replay see the same value.
- Engine functions take the connection as their first argument (`start_workflow(conn, name, input)`, `claim_run(conn, worker_id)`, `execute_run(conn, claimed)`). No global connection.
- A run is only ever executed under a claim. `claim_run` is one statement: `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING ...`. It increments `attempt`, sets `lease_owner` and a 15 s lease (`LEASE_DURATION`). Claimable: `pending` and due, or `running` with an expired lease. A worker claims only runs of workflows registered in its process.
- The worker's heartbeat thread extends the lease every 5 s on its own connection (never the run's connection).
- Fencing: every write for a run (step result, completion, retry, dead, heartbeat) checks `lease_owner = <me> AND attempt = <my attempt>` in the same atomic operation as the write. Step writes: `with conn.transaction():` + `SELECT ... FOR UPDATE` check + `INSERT`. Single-row updates: the check is in the `UPDATE`'s `WHERE`, then check `rowcount`. A failed check raises `LeaseLostError`; never catch it as a workflow failure.
- SIGTERM/SIGINT: the handler only sets a stop flag; the worker finishes the current run, then exits.
- Statuses: `pending`, `running`, `waiting` (parked until a signal), `completed`, `dead` (`failed` was removed in `002_retries.sql`).
- Retries: a failed attempt goes back to `pending` with `next_run_at = now() + retry_delay(attempt)` (exponential backoff from 1 s, cap 10 min, 50-100 % jitter). When `attempt >= max_attempts` (default 5, per run) it becomes `dead`. A claim with `attempt > max_attempts` (the last attempt crashed) marks the run `dead` without running it.
- `attempt` never decreases: it is the fencing token. `deadletter requeue` raises `max_attempts` instead, and keeps the finished steps.
- Side effects: a step that changes the outside world passes `ctx.idempotency_key(step_key)` (`"<run_id>:<step_key>"`) to the receiver, and the receiver drops repeats atomically (`UNIQUE` + `ON CONFLICT DO NOTHING`). Never make an idempotency key inside the step (`uuid4()`): it must be the same on every execution. Exactly-once effect = at-least-once execution + idempotent receiver.
- `ctx.sleep(key, seconds)`: the wake-up time (`now()` + seconds, database clock) is checkpointed as step `key`; until it passes the run is parked as `pending` with `next_run_at` = wake-up time. Never `time.sleep` in a workflow.
- `ctx.wait_for_signal(key, name)`: returns the signal's payload (checkpointed as step `key`), or parks the run as `waiting`. `send_signal` stores the signal (`signals`, PK `(run_id, name)`, first one wins) and wakes a `waiting` run. Both lock the run row first, so check-and-park is atomic (no lost wake-up). Woken runs re-check and may park again.
- Parking raises `Suspended` (a `BaseException`, so `except Exception` cannot swallow it) after the parking transaction commits; `execute_run` catches it and returns. Parking adds 1 to `max_attempts`: waiting is not a failed attempt.
- `ctx.step(key, fn, timeout=s)` runs `fn` in a daemon thread and raises `TimeoutError` after `s` seconds; the thread cannot be killed and may still finish its side effect.

## Stack

Python 3.13, psycopg 3, Postgres 17 (docker compose, host port 5433), pytest, ruff. GitHub Actions CI.

## Layout

- `durable_engine/` the package. `db.py` connection settings, `migrate.py` migration runner, `engine.py` `@workflow`, `start_workflow`, `claim_run`, `WorkflowContext.step`, `execute_run`, `worker.py` worker loop, heartbeat, signals, CLI, `deadletter.py` dead-letter CLI, `api.py` FastAPI app (`POST /runs`, `GET /runs/{id}`, `POST /runs/{id}/signals/{name}`, `GET /health`; imports the modules in `WORKFLOW_MODULES`), `fake_email.py` idempotent fake email service (table `sent_emails`).
- `migrations/` numbered SQL files, applied in filename order, each once.
- `tests/` pytest tests. They need the Postgres from docker compose. They share the dev database: the `conn` fixture (`tests/conftest.py`) deletes only runs of workflows the tests registered.
- `examples/research_agent.py` Gemini research agent (plan, 3 sections, review, approve signal, idempotent publish). Settings: `GEMINI_API_KEY`, `GEMINI_MODEL`, or `FAKE_LLM=1`.
- `scripts/demo_crash.sh` kills a worker mid-run and shows the resume. `Dockerfile` (multi-stage, non-root) and `docker-compose.yml` (postgres, migrate, api, worker-1, worker-2).
- `bench/` chaos benchmark (`chaos.py`, workflow `chaos_agent`) and its results table (`results.md`, one row per benchmark run).
- `docs/learning/` one plain-English explainer per session. `docs/prompts/` the session prompts.

## Commands

```sh
python3.13 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,gemini]"     # install the package, dev tools and the Gemini SDK

docker compose up -d --wait postgres   # start Postgres 17 on localhost:5433 (development, tests)
python -m durable_engine.migrate   # apply new migrations (safe to re-run)

ruff check . && ruff format --check .   # lint and format check (ruff format . to fix)
pytest -v                               # run tests

python -m durable_engine.worker --id w1 --import my_app.workflows   # run a worker (Ctrl-C stops it after the current run)
WORKFLOW_MODULES=my_app.workflows uvicorn durable_engine.api:app --port 8000   # run the HTTP API
python -m durable_engine.deadletter list               # runs that used up their attempts
python -m durable_engine.deadletter requeue <run_id>   # 5 more attempts, resumes after the last finished step

FAKE_LLM=1 scripts/demo_crash.sh        # crash demo (or with GEMINI_API_KEY + GEMINI_MODEL)
FAKE_LLM=1 docker compose up -d --build  # whole system in Docker: API on localhost:8000, 2 workers

python -m bench.chaos --runs 2000   # chaos benchmark (~4 min): random SIGKILLs, checks invariants, appends to bench/results.md

docker compose down                # stop Postgres (add -v to delete its data)
```

`DATABASE_URL` defaults to `postgresql://durable:durable@localhost:5433/durable`. Set it to use another database.
