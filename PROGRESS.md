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

## Next sessions

- [ ] S3: workers, leases, heartbeats, fencing (`FOR UPDATE SKIP LOCKED`, `attempt`)
- [ ] S4: retries, dead-letter, idempotency
- [ ] S5: chaos benchmark (kill workers, prove nothing lost and nothing done twice)
- [ ] S6: timers, signals, HTTP API (FastAPI)
- [ ] S7: Gemini example agent + Docker
- [ ] S8: README + interview notes
