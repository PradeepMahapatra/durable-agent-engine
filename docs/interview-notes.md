# Interview notes

Fifteen questions an interviewer is likely to ask about this project, with answers based
on the code in this repository. Every number comes from [`bench/results.md`](../bench/results.md)
or from a constant in the code.

Short version to open with: *"It is autosave for AI agents. Every finished step of a
workflow is saved in Postgres. If a worker dies, another worker re-runs the workflow
function from the top, and every finished step returns its saved result instead of running
again. I tested it by killing workers every 3 seconds across 12,000 runs: no run was lost,
no email was sent twice, and every result was correct."*

---

### 1. What problem does this solve, and why do AI agents need it?

An agent run is a long chain of slow, expensive, unreliable calls: several LLM calls,
tool calls, and side effects like sending an email. If the process dies at step 7 of 10,
a plain script loses everything: it either gives up, or starts from step 1, paying for
the LLM calls again and maybe sending the email twice. This engine saves each finished
step in Postgres (`step_results`), so a crashed run continues at step 7 on another worker.

### 2. Walk me through what happens when a worker crashes mid-run.

1. Worker A claims the run: `attempt` becomes 1, `lease_owner = 'A'`, and the lease expires
   15 s later (`LEASE_DURATION`). A heartbeat thread pushes the expiry forward every 5 s.
2. A finishes `plan` and `section-0`; each output is inserted into `step_results`.
3. A is killed with `SIGKILL` during `section-1`. Its heartbeats stop.
4. 15 s later the lease has expired, so the run is claimable again. Worker B claims it:
   `attempt` becomes 2, `lease_owner = 'B'`.
5. B calls the workflow function from the top. `ctx.step("plan", ...)` and
   `ctx.step("section-0", ...)` find their rows and return the stored outputs without
   calling the LLM. `section-1` has no row, so B calls the LLM for it and carries on.

`scripts/demo_crash.sh` shows exactly this, and prints which worker made which LLM call.

### 3. How does replay work, and what is the determinism rule?

The engine does not save the Python stack. It saves step outputs and re-runs the function.
For that to land in the same place, the code *between* steps must make the same decisions
given the same input and the same step outputs. So anything that can differ between runs
(the time, random numbers, uuids, file reads, network, LLM calls) goes inside a step,
where it is recorded once. Step keys must be unique within a run, so a loop puts its index
in the key (`f"section-{i}"`). The engine catches a key used twice in one execution, but it
cannot detect other non-determinism: that is a rule the workflow author must follow.

### 4. How do you make sure two workers never run the same run at the same time?

Claiming is one SQL statement (`claim_run` in `engine.py`):

```sql
UPDATE workflow_runs SET status = 'running', attempt = attempt + 1, lease_owner = ..., ...
WHERE id = (SELECT id FROM workflow_runs WHERE <claimable>
            ORDER BY next_run_at LIMIT 1 FOR UPDATE SKIP LOCKED)
RETURNING ...
```

`FOR UPDATE` locks the chosen row, so a second worker cannot pick the same one. `SKIP LOCKED`
makes it skip rows that are locked right now and take the next one, instead of waiting.
Because the SELECT and the UPDATE are one statement, there is no gap between "I found a
free run" and "I took it" (a time-of-check to time-of-use race). A test
(`test_four_workers_run_200_workflows_exactly_once`) checks that 4 workers sharing 200 runs
execute each one exactly once.

### 5. What is a lease, and why not just keep a lock for the whole run?

A lease is a lock with an expiry time: `lease_owner` and `lease_expires_at`. A database row
lock would be released when the worker's connection dies, but holding a transaction open
for a minutes-long agent run is bad for Postgres, and a worker that hangs without dying
would hold it forever. A lease expires on its own, so a dead or stuck worker's runs come
back automatically. The heartbeat thread (`worker.py`) renews it every 5 s
(`LEASE_DURATION / 3`), on its own connection, so a slow step does not lose the lease.
The expiry is computed with the database's `now()`, so workers with wrong clocks cannot
disagree about it.

### 6. A worker freezes for 20 seconds, its lease expires and another worker takes over. Then it wakes up. What stops it from writing?

Fencing. Every claim increments `attempt`, which never goes down, so `(lease_owner,
attempt)` identifies one specific claim. Every write checks it atomically:

- A step checkpoint runs in a transaction: `SELECT ... FOR UPDATE` on the run row checks
  `lease_owner = me AND attempt = my attempt`, then the `INSERT` into `step_results`. The
  row lock means the lease cannot change between the check and the insert.
- Completion, retry, parking and heartbeat are single `UPDATE`s with the check in the
  `WHERE` clause; zero rows updated means the lease was lost.

A failed check raises `LeaseLostError`. The worker abandons the run and does not count it
as a workflow failure. This is the "fencing token" idea from Martin Kleppmann's writing on
distributed locks. A test (`test_worker.py`) steals a lease and checks that the old
worker's writes are rejected.

### 7. Can a step run twice? How do you avoid sending an email twice?

Yes, a step can run twice: if the worker crashes after the email was sent but before the
step row is committed, the next worker cannot know the email went out and sends it again.
No engine can prevent that, because the email service and the database cannot commit
together. So the engine promises **at-least-once execution**, and side effects are made
idempotent:

- `ctx.idempotency_key("publish")` returns `"<run_id>:publish"`, the same text on every
  attempt.
- The receiver stores it in a `UNIQUE` column and inserts with `ON CONFLICT DO NOTHING`
  (`fake_email.py`), so a repeat is dropped atomically.

**Exactly-once effect = at-least-once execution + idempotent receiver.** The key must never
be generated inside the step (for example with `uuid4()`): it would be different on the
retry and the receiver could not recognise the duplicate. A test
(`test_crash_between_sending_email_and_recording_step_sends_one_email`) simulates exactly
that crash and checks that one email arrives. When I broke the key on purpose so that it
changed per attempt, the same test saw 2 emails, which shows the test can catch the bug.

### 8. How did you test that it actually works under crashes?

`bench/chaos.py` starts 4 worker processes and `SIGKILL`s a random one every 3 s (starting a
replacement). Each workflow makes 3 fake LLM calls, a tool call and an email. Afterwards it
checks the invariants *without trusting the engine*: emails are counted by recipient
address rather than by idempotency key, and each result is compared with a value
computed in plain Python.

| runs | kills | runs resumed | throughput | p50 / p95 latency | lost | duplicate emails | wrong results |
|---|---|---|---|---|---|---|---|
| 2,000 | 67 | 63 | 9.5 runs/s | 0.39 s / 0.57 s | 0 | 0 | 0 |
| 10,000 | 324 | 314 | 9.9 runs/s | 0.38 s / 0.58 s | 0 | 0 | 0 |

Besides that, the pytest suite has targeted tests, and I checked several of them by
breaking the code on purpose (removing `SKIP LOCKED`, removing a fencing check, changing the
idempotency key per attempt) and watching the right test fail.

### 9. The benchmark saved only about 1 % of LLM calls. Isn't that a weak result?

The number is honest but it measures a short workflow. In the 10,000-run benchmark,
30,281 LLM calls were made; an engine that restarts a killed run from step 1 would have
made 30,631, so 350 calls (1.1 %) were saved. Only about 3 % of runs were resumed at all,
and each had at most 3 LLM calls finished before the kill. The saving per crash grows with
how much work the run had done: for an agent that is 40 steps into a run, a restart from
scratch repeats 40 calls and this engine repeats at most one. The main result of the
benchmark is the correctness columns: 0 lost runs, 0 duplicate emails, 0 wrong results
across 391 kills.

### 10. What happens when a step keeps failing?

An exception in the workflow fails the attempt. `execute_run` sets the run back to
`pending` with `next_run_at = now() + retry_delay(attempt)`: exponential backoff starting at
1 s and doubling, capped at 10 minutes, and the real wait is a random 50-100 % of that
(jitter), so runs that failed together because an API was down do not all retry in the
same instant. After `max_attempts` (default 5) the run becomes `dead`. If the last attempt
*crashed* instead of raising, it never reached that code, so a claim with
`attempt > max_attempts` marks the run dead without running it; otherwise a workflow that
kills its worker would be retried forever. `python -m durable_engine.deadletter requeue <id>`
gives it 5 more attempts and keeps the finished steps.

### 11. Why does `attempt` never go back down, even on requeue?

Because it is also the fencing token. If requeue reset it to 0, a new claim could get
`attempt = 1` again, and an old frozen worker holding `attempt = 1` from before could pass
the fencing check. So requeue raises `max_attempts` instead (`attempt + 5`). One number
then does two jobs safely: it counts attempts and it orders claims.

### 12. How do durable timers and human approval work without a worker waiting?

`ctx.sleep(key, seconds)` saves the wake-up time (`now()` + seconds, database clock) as step
`key`, then parks the run as `pending` with `next_run_at` = that time and frees the worker.
On replay the saved time is read back, so restarting does not restart the timer.

`ctx.wait_for_signal(key, name)` returns the signal's payload if it has arrived; otherwise
it parks the run as `waiting`. `POST /runs/{id}/signals/approve` stores the signal (first one
wins, primary key `(run_id, name)`) and sets a `waiting` run back to `pending`. The risk is a
**lost wake-up**: the worker checks "no signal yet", the signal arrives and finds the run
not yet `waiting`, then the worker parks it forever. Both sides lock the run row first, so
the check-and-park and the store-and-wake cannot interleave. It is the same problem
condition variables solve in operating systems. Parking raises `Suspended`, a
`BaseException`, so a workflow's `except Exception` cannot swallow it, and it gives the
attempt back, since waiting is not a failure.

### 13. Why Postgres instead of Redis, Kafka, or Temporal?

The project goal was to build the mechanism myself and understand every part, so Temporal
or Celery would have hidden exactly what I wanted to learn. Postgres alone is enough for a
correct work queue: transactions, row locks and `SKIP LOCKED` give claiming and fencing,
and the checkpoints and the queue live in the same database, so "save this step" and
"check I still own the run" are one transaction. With Redis plus a separate database, those
would be two systems that could disagree. The cost: one Postgres is a throughput ceiling
and a single point of failure.

### 14. What are the main limitations, and what would you change for production?

- **Polling:** idle workers poll every 0.5 s. `LISTEN/NOTIFY` would start runs faster and
  query less.
- **Recovery time:** a crashed run waits up to 15 s for its lease to expire. A shorter lease
  recovers faster but risks taking runs from workers that are only slow.
- **Timeouts cannot kill:** `ctx.step(..., timeout=s)` runs the function in a daemon thread,
  and Python cannot kill a thread, so a timed-out step may still finish its side effect.
  Idempotency keys cover that; a subprocess per step would be the stronger fix.
- **API connections:** the API opens one database connection per request; a pool
  (`psycopg_pool`) would fix it.
- **Determinism is not enforced:** changing a workflow's code while runs are in flight can
  break their replay. Temporal handles this with workflow versioning; this engine does not.
- **One database:** high availability would need Postgres replication and failover.

### 15. What was the hardest bug, or the most surprising thing you learned?

Two things stand out. First, the crash demo found a real bug that the unit tests had
missed: tests shared the development database, left runs behind, and a real worker later
claimed them. The fix was to make the test fixture clean up after each test as well as
before. Second, the "last attempt crashed" case: a run whose code kills the worker never
reaches the retry logic, so without the `attempt > max_attempts` check at claim time it
would be retried forever. Both taught me that crash paths need their own tests, because
the normal error-handling code never runs on them.
