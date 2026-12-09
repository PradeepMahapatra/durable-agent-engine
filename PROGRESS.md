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

## Next sessions

- [ ] S5: chaos benchmark (kill workers, prove nothing lost and nothing done twice)
- [ ] S6: timers, signals, HTTP API (FastAPI)
- [ ] S7: Gemini example agent + Docker
- [ ] S8: README + interview notes
