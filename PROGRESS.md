# Progress

## S1: scaffold + schema (done)

- [x] `pyproject.toml` (package `durable_engine`), `.gitignore`, `.env.example`, `docker-compose.yml` (Postgres 17, port 5433)
- [x] `migrations/001_init.sql` (`workflow_runs`, `step_results`, claim indexes) and `python -m durable_engine.migrate`
- [x] `CLAUDE.md` and `PROGRESS.md`
- [x] GitHub Actions CI: ruff + pytest with a Postgres 17 service
- [x] Smoke test: connects to Postgres, checks both tables exist, checks migrations re-run as a no-op
- [x] `docs/learning/S1.md`
- [x] ruff clean, pytest green, committed and pushed

## Next sessions

- [ ] S2: core engine (`@workflow`, `ctx.step`, checkpoint + replay)
- [ ] S3: workers, leases, heartbeats, fencing (`FOR UPDATE SKIP LOCKED`, `attempt`)
- [ ] S4: retries, dead-letter, idempotency
- [ ] S5: chaos benchmark (kill workers, prove nothing lost and nothing done twice)
- [ ] S6: timers, signals, HTTP API (FastAPI)
- [ ] S7: Gemini example agent + Docker
- [ ] S8: README + interview notes
