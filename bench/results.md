# Chaos benchmark results

Produced by `python -m bench.chaos --runs M`: N worker processes execute M
five-step workflows (3 fake LLM calls of 20-200 ms, 1 tool call, 1 email) while a
random worker is SIGKILLed every few seconds and replaced. Lease 15 s, heartbeat 5 s,
max_attempts 5. Metrics are explained in `docs/learning/S5.md`.

Machine: macOS-26.6.2-arm64-arm-64bit-Mach-O, Python 3.13.7, Postgres 17 in Docker.

| date | runs | workers | kill every (s) | kills | runs resumed | duration (s) | throughput (runs/s) | p50 latency (s) | p95 latency (s) | LLM calls | LLM calls, naive | LLM calls saved | lost runs | duplicate emails | wrong results |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-09 | 2,000 | 4 | 3 | 67 | 63 | 211 | 9.5 | 0.39 | 0.57 | 6,055 | 6,130 | 75 (1.2%) | 0 | 0 | 0 |
| 2026-12-09 | 10,000 | 4 | 3 | 324 | 314 | 1013 | 9.9 | 0.38 | 0.58 | 30,281 | 30,631 | 350 (1.1%) | 0 | 0 | 0 |
