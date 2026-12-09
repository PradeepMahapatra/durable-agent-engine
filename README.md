# durable-agent-engine

**Autosave for AI agents.** If the machine running your agent crashes halfway through,
another one picks up at the last finished step: no lost work, no LLM call paid for twice,
no email sent twice.

[![CI](https://github.com/PradeepMahapatra/durable-agent-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/PradeepMahapatra/durable-agent-engine/actions/workflows/ci.yml)

A small durable execution engine in Python 3.13 and Postgres 17, written from scratch
with raw SQL (no ORM, no Temporal, no Celery) so every part is visible and explainable.

```python
from durable_engine.engine import workflow


@workflow
def research_agent(ctx, topic):
    titles = ctx.step("plan", lambda: plan(topic))  # LLM call, checkpointed
    sections = [
        ctx.step(f"section-{i}", lambda t=t: write(topic, t))  # one checkpoint per call
        for i, t in enumerate(titles)
    ]
    ctx.wait_for_signal("approval", "approve")  # a human approves; no worker waits
    ctx.sleep("embargo", 3600)  # durable timer, survives restarts
    return ctx.step("publish", lambda: publish(sections, ctx.idempotency_key("publish")))
```

Kill the worker in the middle of `section-1`: a new worker replays `plan` and `section-0`
from the database without calling the LLM again, and continues with `section-1`.

## Architecture

```mermaid
flowchart LR
    client(["Client, UI or webhook"])
    api["HTTP API (FastAPI)"]
    db[("Postgres<br/>workflow_runs, step_results,<br/>signals")]
    w1["worker-1"]
    w2["worker-2"]
    ext["LLM API, tools,<br/>idempotent side effects"]

    client -->|"POST /runs, GET /runs/{id},<br/>POST /runs/{id}/signals/{name}"| api
    api -->|"insert runs and signals,<br/>read status and steps"| db
    w1 & w2 -->|"claim (FOR UPDATE SKIP LOCKED),<br/>heartbeat lease, fenced writes"| db
    w1 & w2 -->|"step functions"| ext
```

Postgres is the only piece of infrastructure and the only source of truth. Workers are
stateless: any number can run, they can be killed at any moment, and they coordinate only
through rows and row locks.

## How it works

```mermaid
stateDiagram-v2
    [*] --> pending: POST /runs
    pending --> running: a worker claims it
    running --> completed: workflow returns
    running --> pending: error, attempts left (backoff)<br/>or ctx.sleep (timer)
    running --> waiting: ctx.wait_for_signal, no signal yet
    waiting --> pending: send_signal
    running --> running: worker died, lease expired,<br/>another worker claims it
    running --> dead: error, no attempts left
    dead --> pending: deadletter requeue
```

**Steps and replay.** A workflow is ordinary Python. Each piece of real work goes through
`ctx.step(key, fn)`. When `fn` finishes, its JSON output is saved in `step_results` under
`(run_id, key)`. To resume a run, a worker simply calls the workflow function again from
the top; every step that already has a row returns the stored output instead of calling
`fn`. The price is the **determinism rule**: code *between* steps must make the same
decisions every time, so time, randomness, I/O and LLM calls belong inside steps.

**Leases and heartbeats.** A worker claims a run with one SQL statement:
`UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1)`. The row lock stops two
workers from taking the same run, and `SKIP LOCKED` lets them take different runs without
waiting for each other. The claim sets a 15 s lease (`lease_owner`, `lease_expires_at`) that a
heartbeat thread renews every 5 s. If the worker dies, the heartbeats stop, the lease
expires, and another worker claims the run.

**Fencing.** A worker that was only *paused* (a long GC pause, a frozen VM) may wake up
after its lease was taken over and still believe it owns the run. Every claim increments
`attempt`, and every write (checkpoint, completion, retry, heartbeat) checks
`lease_owner = me AND attempt = my attempt` in the same transaction, holding the run's
row lock. A stale worker's write changes nothing and raises `LeaseLostError`.

**Idempotency.** A crash can always land between "the email was sent" and "the step was
recorded", so a step can run more than once. The engine therefore guarantees
**at-least-once execution**, and `ctx.idempotency_key(step)` (`"<run_id>:<step>"`, the
same on every retry) lets the receiver drop repeats:
**exactly-once effect = at-least-once execution + idempotent receiver.** The bundled fake
email service shows the receiver side: a `UNIQUE` key and `INSERT ... ON CONFLICT DO NOTHING`.

**Retries, timers, signals.** A failed attempt goes back to `pending` with `next_run_at`
pushed back by exponential backoff with jitter (about 1 s, 2 s, 4 s ..., capped at
10 min); after `max_attempts` (5) the run is `dead` and can be requeued from the CLI.
`ctx.sleep` saves its wake-up time as a step and parks the run until then.
`ctx.wait_for_signal` parks the run as `waiting` until `POST /runs/{id}/signals/{name}`
arrives; both sides lock the run row, so a signal cannot slip in between "not there yet"
and "park" (a lost wake-up).

## Results

`bench/chaos.py` runs workflows on 4 worker processes and `SIGKILL`s a random worker
every 3 s (replacing it), then checks the invariants independently of the engine: every
run completed, exactly one email per run (counted by recipient address, not by key), and
every result equal to a value computed without the engine. From
[`bench/results.md`](bench/results.md):

| date | runs | workers | kill every (s) | kills | runs resumed | duration (s) | throughput (runs/s) | p50 latency (s) | p95 latency (s) | LLM calls | LLM calls, naive | LLM calls saved | lost runs | duplicate emails | wrong results |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-09 | 2,000 | 4 | 3 | 67 | 63 | 211 | 9.5 | 0.39 | 0.57 | 6,055 | 6,130 | 75 (1.2%) | 0 | 0 | 0 |
| 2026-12-09 | 10,000 | 4 | 3 | 324 | 314 | 1013 | 9.9 | 0.38 | 0.58 | 30,281 | 30,631 | 350 (1.1%) | 0 | 0 | 0 |

Each workflow has 5 steps: 3 fake LLM calls of 20-200 ms, a tool call and an email.
Machine: macOS on arm64, Python 3.13.7, Postgres 17 in Docker; lease 15 s, heartbeat 5 s,
max_attempts 5.

- **Correctness held under 391 kills:** 0 lost runs, 0 duplicate emails, 0 wrong results.
- **LLM calls saved is small here on purpose:** each run has only 3 LLM calls, so a killed
  run had at most 3 finished LLM calls to lose. "Naive" is an engine that restarts a killed run
  from step 1. The saving grows with the work a run has done before it crashes; a long
  agent run with many steps would repeat almost everything under a naive engine.
- **p95 stays at a normal run's latency** because about 3 % of runs were resumed; those
  runs waited for the 15 s lease to expire, which is the cost of the lease length.

## Design trade-offs

| Choice | Why | What it costs |
|---|---|---|
| Postgres as the only infrastructure | Transactions, row locks and `SKIP LOCKED` give a correct work queue; one system to run, back up and reason about | Throughput is bounded by one database; the database is a single point of failure |
| Replay instead of saving program state | Workflows stay plain Python functions; checkpoints are small JSON values | The determinism rule must be followed by hand; the engine cannot detect a violation |
| At-least-once + idempotency keys | Exactly-once across two systems is impossible; this is honest and composable | Every side effect needs a receiver that accepts an idempotency key |
| 15 s leases, 5 s heartbeats | A paused worker is not declared dead too eagerly | A crashed worker's run waits up to 15 s before it resumes |
| Workers poll every 0.5 s when idle | Simple, no extra moving parts | Up to 0.5 s of extra latency; `LISTEN/NOTIFY` would remove it |
| `attempt` is both the fencing token and the retry counter | One monotonic number; never reset, even on requeue (`max_attempts` is raised instead) | A crash uses up an attempt like an error does |
| Step timeouts with a thread | No extra process per step | Python cannot kill a thread: a timed-out step may still finish its side effect (idempotency covers it) |
| One DB connection per API request | Simple to follow | Connection setup on every request; a pool (`psycopg_pool`) is the upgrade |
| Raw SQL, no ORM | Every query, lock and transaction is visible in the code | More SQL to write by hand |

## Quickstart

Needs Python 3.13 and Docker.

```sh
git clone https://github.com/PradeepMahapatra/durable-agent-engine.git
cd durable-agent-engine
python3.13 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev,gemini]"

docker compose up -d --wait postgres     # Postgres 17 on localhost:5433
python -m durable_engine.migrate
pytest                                   # the test suite (needs the Postgres above)
```

See a crash and a resume (`FAKE_LLM=1` needs no API key; set `GEMINI_API_KEY` and
`GEMINI_MODEL` instead to use Gemini):

```sh
FAKE_LLM=1 scripts/demo_crash.sh
```

Run the whole system in Docker (API on `localhost:8000`, 2 workers) and drive it over HTTP:

```sh
FAKE_LLM=1 docker compose up -d --build
curl -X POST localhost:8000/runs -H 'content-type: application/json' \
     -d '{"workflow": "research_agent", "input": "Durable execution for AI agents"}'
curl localhost:8000/runs/<id>                                   # status and finished steps
curl -X POST localhost:8000/runs/<id>/signals/approve -H 'content-type: application/json' \
     -d '{"by": "me"}'
```

Other tools:

```sh
python -m durable_engine.worker --id w1 --import my_app.workflows   # run a worker
python -m durable_engine.deadletter list                            # runs that used up their attempts
python -m durable_engine.deadletter requeue <run_id>                # retry one from its last step
python -m bench.chaos --runs 2000                                   # the chaos benchmark (~4 min)
```

## Project layout

| Path | What it is |
|---|---|
| [`durable_engine/engine.py`](durable_engine/engine.py) | `@workflow`, `ctx.step`, `ctx.sleep`, `ctx.wait_for_signal`, claiming, fencing, retries |
| [`durable_engine/worker.py`](durable_engine/worker.py) | worker loop, heartbeat thread, graceful SIGTERM |
| [`durable_engine/api.py`](durable_engine/api.py) | FastAPI app |
| [`durable_engine/deadletter.py`](durable_engine/deadletter.py) | dead-letter CLI |
| [`migrations/`](migrations/) | the schema, as numbered SQL files |
| [`examples/research_agent.py`](examples/research_agent.py) | Gemini agent: plan, 3 sections, review, approval, publish |
| [`bench/`](bench/) | chaos benchmark and its results |
| [`docs/learning/`](docs/learning/) | a plain-English explainer for each of the 8 build sessions |
| [`docs/interview-notes.md`](docs/interview-notes.md) | likely interview questions, answered from this code |
