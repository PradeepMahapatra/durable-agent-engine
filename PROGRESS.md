# Progress

## S1: scaffold + schema (done)

- [x] `pyproject.toml` (package `durable_engine`), `.gitignore`, `.env.example`, `docker-compose.yml` (Postgres 17, port 5433)
- [x] `migrations/001_init.sql` (`workflow_runs`, `step_results`, claim indexes) and `python -m durable_engine.migrate`
- [x] `CLAUDE.md` and `PROGRESS.md`
- [x] GitHub Actions CI: ruff + pytest with a Postgres 17 service
- [x] Smoke test: connects to Postgres, checks both tables exist, checks migrations re-run as a no-op
- [x] `docs/learning/S1.md`
- [x] ruff clean, pytest green, committed and pushed

## S2: core single-process engine (done)

- [x] `@workflow` decorator with a registry; `start_workflow(conn, name, input)` inserts a run, returns its id
- [x] `WorkflowContext.step(key, fn)`: replays the stored output, or runs `fn` and stores the output in one `INSERT`
- [x] `run_once(conn, run_id)`: marks running, executes, marks completed with the result or failed with the traceback
- [x] Clear errors: non-JSON output (`TypeError`), duplicate step key (`ValueError`), unknown workflow name
- [x] Tests: 4-step workflow completes; crash after step 2 then re-run does not execute steps 1-2 again; duplicate key; non-JSON output
- [x] `docs/learning/S2.md`
- [x] ruff clean, pytest green, committed and pushed

## S3: workers, leases, fencing (done)

- [x] `python -m durable_engine.worker --id w1 [--import MODULE]`: claim and execute loop
- [x] `claim_run`: one `UPDATE ... WHERE id = (SELECT ... FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING`; increments `attempt`, 15 s lease; expired leases are claimable
- [x] Heartbeat thread (own connection) extends the lease every 5 s while the run executes
- [x] Fencing on every write (step result, completion, failure, heartbeat): `lease_owner` AND `attempt`; `LeaseLostError` stops the run
- [x] SIGTERM / SIGINT: finish the current run, then exit 0
- [x] `run_once` replaced by `claim_run` + `execute_run`; S2 tests moved onto them
- [x] Tests: 4 workers x 200 workflows exactly once; stolen lease cannot write (step, completion, failure); dead worker's run resumed from its last finished step; heartbeat; SIGTERM
- [x] `docs/learning/S3.md`
- [x] ruff clean, pytest green, committed and pushed

## S4: retries, dead-letter, idempotency (done)

- [x] `002_retries.sql`: `max_attempts` (default 5); status `failed` replaced by `dead`
- [x] Failed attempt: back to `pending`, `next_run_at = now() + retry_delay(attempt)` (exponential backoff + jitter); `dead` after `max_attempts`; crash loops also end `dead`
- [x] `python -m durable_engine.deadletter list | requeue <run_id>` (requeue keeps steps and the fencing token)
- [x] Optional per-step timeout: `ctx.step(key, fn, timeout=s)`
- [x] `ctx.idempotency_key(step_key)` = `"run_id:step_key"`; fake email service on `sent_emails` (`UNIQUE` key, `ON CONFLICT DO NOTHING`)
- [x] Tests: backoff timing; dead after max attempts; crash loop goes dead; requeue; crash between sending and recording sends exactly one email; step timeout
- [x] `docs/learning/S4.md` (exactly-once effect = at-least-once execution + idempotent receiver)
- [x] ruff clean, pytest green, committed and pushed

## S5: chaos benchmark (done)

- [x] `python -m bench.chaos --runs M`: 4 worker processes, M five-step workflows (3 fake LLM calls of 20-200 ms, 1 tool call, 1 idempotent email), a random worker SIGKILLed every 3 s and replaced
- [x] Invariants checked independently of the engine: 0 lost runs, 0 duplicate emails (counted by recipient), every email sent, every result correct; exit code 1 on failure
- [x] Metrics: kills, runs resumed, throughput, p50/p95 latency, LLM calls made vs naive restart (saved)
- [x] `bench/results.md`: M=2,000 (67 kills) and M=10,000 (324 kills), all invariants passed, so no root-cause fix was needed
- [x] `docs/learning/S5.md`
- [x] ruff clean, pytest green, committed and pushed

## S6: timers, signals, HTTP API (done)

- [x] `004_timers_signals.sql`: status `waiting`; table `signals` (PK `(run_id, name)`)
- [x] `ctx.sleep(key, seconds)`: wake-up time checkpointed once (database clock); run parked as `pending` with `next_run_at`; survives worker restarts
- [x] `ctx.wait_for_signal(key, name)` and `send_signal`: signal before or after the wait; run row lock prevents lost wake-ups; first signal with a name wins
- [x] Parking raises `Suspended` (BaseException) and gives the attempt back (`max_attempts + 1`)
- [x] FastAPI app `durable_engine/api.py`: `POST /runs`, `GET /runs/{id}`, `POST /runs/{id}/signals/{name}`, `GET /health`
- [x] Tests: sleep across a real worker-process restart; signal before and after the wait; first signal wins; every API endpoint and error code
- [x] `docs/learning/S6.md`
- [x] ruff clean, pytest green, committed and pushed

## S7: Gemini example agent + Docker (done)

- [x] `examples/research_agent.py`: plan -> 3 sections -> review -> wait for "approve" -> idempotent publish (newsletter via the fake email service); `GEMINI_API_KEY`, `GEMINI_MODEL`; SDK retries 429/503; `FAKE_LLM=1` fake
- [x] `scripts/demo_crash.sh`: SIGKILL the worker mid-run, start another, show that finished LLM calls are not repeated
- [x] Multi-stage, non-root `Dockerfile`; `.dockerignore`; compose: postgres, migrate, api (health check), worker-1, worker-2; CI builds the image
- [x] Tests with a fake LLM (never the real API): approval + single publish; crash mid-run repeats only the interrupted call; bad plan is asked again; built-in fake; missing settings
- [x] Fixed: test runs left in the dev database were picked up by real workers (fixture now also cleans up after each test)
- [x] `docs/learning/S7.md`
- [x] ruff clean, pytest green, committed and pushed

## S8: README + interview notes (done)

- [x] `README.md`: pitch ("autosave for AI agents"), mermaid architecture and run-status diagrams, how it works (steps, replay, leases, fencing, idempotency, retries, timers, signals), results table copied from `bench/results.md`, design trade-offs, quickstart, layout
- [x] `docs/interview-notes.md`: 15 interview questions answered from the code; numbers only from `bench/results.md` and code constants
- [x] `docs/learning/S8.md`
- [x] ruff clean, pytest green, committed and pushed

All sessions done.
