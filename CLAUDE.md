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
- Do not add a dependency without asking. FastAPI arrives in S6, Gemini SDK in S7, nothing else.
- Schema changes only through a new numbered file in `migrations/` (`002_...sql`). Never edit a migration that has been applied.
- Connections are autocommit (`durable_engine.db.connect()`). Any group of statements that must succeed or fail together goes in `with conn.transaction():`.
- Every `UPDATE workflow_runs` sets `updated_at = now()`. There is no trigger.
- Time for leases, heartbeats and timers comes from the database (`now()`), never from the worker's clock.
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
- Fencing: every write for a run (step result, completion, failure, heartbeat) checks `lease_owner = <me> AND attempt = <my attempt>` in the same atomic operation as the write. Step writes: `with conn.transaction():` + `SELECT ... FOR UPDATE` check + `INSERT`. Single-row updates: the check is in the `UPDATE`'s `WHERE`, then check `rowcount`. A failed check raises `LeaseLostError`; never catch it as a workflow failure.
- SIGTERM/SIGINT: the handler only sets a stop flag; the worker finishes the current run, then exits.

## Stack

Python 3.13, psycopg 3, Postgres 17 (docker compose, host port 5433), pytest, ruff. GitHub Actions CI.

## Layout

- `durable_engine/` the package. `db.py` connection settings, `migrate.py` migration runner, `engine.py` `@workflow`, `start_workflow`, `claim_run`, `WorkflowContext.step`, `execute_run`, `worker.py` worker loop, heartbeat, signals, CLI.
- `migrations/` numbered SQL files, applied in filename order, each once.
- `tests/` pytest tests. They need the Postgres from docker compose. They share the dev database: the `conn` fixture (`tests/conftest.py`) deletes only runs of workflows the tests registered.
- `docs/learning/` one plain-English explainer per session. `docs/prompts/` the session prompts.

## Commands

```sh
python3.13 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"            # install the package and dev tools

docker compose up -d --wait        # start Postgres 17 on localhost:5433
python -m durable_engine.migrate   # apply new migrations (safe to re-run)

ruff check . && ruff format --check .   # lint and format check (ruff format . to fix)
pytest -v                               # run tests

python -m durable_engine.worker --id w1 --import my_app.workflows   # run a worker (Ctrl-C stops it after the current run)

docker compose down                # stop Postgres (add -v to delete its data)
```

`DATABASE_URL` defaults to `postgresql://durable:durable@localhost:5433/durable`. Set it to use another database.
