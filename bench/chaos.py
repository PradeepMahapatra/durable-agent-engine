"""Chaos benchmark: SIGKILL workers at random while they execute thousands of workflows, then
check that no run was lost, no email was sent twice, and every result is right.

    python -m bench.chaos --runs 2000
    python -m bench.chaos --runs 10000

Starts --workers worker processes, kills a random one every --kill-every seconds and starts
a replacement, waits until every run has finished, checks the invariants, prints a report
and appends a row to bench/results.md. Exit code 1 if an invariant fails.
"""

import argparse
import functools
import platform
import random
import subprocess
import sys
import tempfile
import time
from datetime import date
from pathlib import Path

import psycopg

from durable_engine.db import connect
from durable_engine.engine import start_workflow, workflow
from durable_engine.fake_email import send_email
from durable_engine.migrate import apply_migrations

LLM_STEPS = ["plan", "draft", "review"]
STALL_SECONDS = 60  # no run finished for this long: something is stuck, stop and report
REPO = Path(__file__).resolve().parent.parent
RESULTS = REPO / "bench" / "results.md"

# --- The workflow the workers run -----------------------------------------------------------


@functools.cache
def counter_conn() -> psycopg.Connection:
    """One connection per worker process for counting calls (a worker runs one run at a time)."""
    return connect()


def count_call(ctx, kind: str) -> None:
    # Counted before the call: a call cut off by a kill was still made (and paid for).
    counter_conn().execute(
        "INSERT INTO bench_calls (run_id, kind) VALUES (%s, %s)", (ctx.claimed.run_id, kind)
    )


def fake_llm(ctx, prompt: str) -> dict:
    count_call(ctx, "llm")
    time.sleep(random.uniform(0.02, 0.2))
    # `attempt` records which attempt really made the call; the report uses it to count
    # how often later attempts replayed this answer instead of calling the LLM again.
    return {"text": f"llm[{prompt}]", "attempt": ctx.claimed.attempt}


def fake_tool(ctx, n: int) -> int:
    count_call(ctx, "tool")
    return n * n


def fake_send(ctx, n: int, text: str) -> int:
    count_call(ctx, "email")
    return send_email(f"user{n}@chaos.example", f"Task {n}", text, ctx.idempotency_key("send"))


@workflow
def chaos_agent(ctx, n):
    plan = ctx.step("plan", lambda: fake_llm(ctx, f"plan {n}"))
    facts = ctx.step("lookup", lambda: fake_tool(ctx, n))
    draft = ctx.step("draft", lambda: fake_llm(ctx, f"draft {plan['text']} {facts}"))
    review = ctx.step("review", lambda: fake_llm(ctx, f"review {draft['text']}"))
    email_id = ctx.step("send", lambda: fake_send(ctx, n, review["text"]))
    return {"answer": review["text"], "email_id": email_id}


def expected_answer(n: int) -> str:
    """What chaos_agent must return for input n, computed without the engine."""
    return f"llm[review llm[draft llm[plan {n}] {n * n}]]"


# --- The benchmark --------------------------------------------------------------------------


def start_worker(worker_id: str, log_dir: Path) -> subprocess.Popen:
    with open(log_dir / f"{worker_id}.log", "w") as log:
        return subprocess.Popen(
            [sys.executable, "-m", "durable_engine.worker", "--id", worker_id]
            + ["--import", "bench.chaos"],
            cwd=REPO,
            stdout=log,
            stderr=subprocess.STDOUT,
        )


def prepare(conn: psycopg.Connection, runs: int) -> None:
    apply_migrations(conn)
    # Bench-only scratch table, not part of the engine's schema, so not a migration.
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS bench_calls (
            run_id uuid        NOT NULL,
            kind   text        NOT NULL,  -- 'llm', 'tool' or 'email'
            at     timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    conn.execute("TRUNCATE bench_calls")
    conn.execute("DELETE FROM workflow_runs WHERE name = 'chaos_agent'")
    conn.execute("DELETE FROM sent_emails WHERE to_address LIKE '%@chaos.example'")
    with conn.transaction():  # one commit for all inserts: much faster than one each
        for n in range(runs):
            start_workflow(conn, "chaos_agent", n)


def run_chaos(conn: psycopg.Connection, args: argparse.Namespace) -> tuple[int, int]:
    """Run workers and kill them until every run has finished (or stalled). Return
    (kills, unexpected worker exits)."""
    log_dir = Path(tempfile.mkdtemp(prefix="chaos-logs-"))
    print(f"worker logs: {log_dir}")
    workers: dict[str, subprocess.Popen] = {}
    started = 0

    def spawn() -> None:
        nonlocal started
        started += 1
        workers[f"w{started}"] = start_worker(f"w{started}", log_dir)

    for _ in range(args.workers):
        spawn()
    kills = unexpected_exits = 0
    next_kill = time.monotonic() + args.kill_every
    last_done, last_progress = -1, time.monotonic()
    try:
        while True:
            done = conn.execute(
                """
                SELECT count(*) FROM workflow_runs
                WHERE name = 'chaos_agent' AND status IN ('completed', 'dead')
                """
            ).fetchone()[0]
            now = time.monotonic()
            if done == args.runs:
                break
            if done > last_done:
                last_done, last_progress = done, now
            elif now - last_progress > STALL_SECONDS:
                print(f"stalled at {done}/{args.runs} finished runs")
                break

            for worker_id, proc in list(workers.items()):
                if proc.poll() is not None:  # died although we did not kill it: a bug
                    unexpected_exits += 1
                    del workers[worker_id]
                    spawn()
            if now >= next_kill:
                victim = workers.pop(random.choice(list(workers)))
                victim.kill()  # SIGKILL: no cleanup, like a power cut or the OOM killer
                victim.wait()
                kills += 1
                spawn()
                next_kill = now + args.kill_every
            time.sleep(0.2)
    finally:
        for proc in workers.values():
            proc.terminate()  # SIGTERM: finish the current run, then exit
        for proc in workers.values():
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                proc.kill()
    return kills, unexpected_exits


def measure(conn: psycopg.Connection, runs: int, started_at) -> dict:
    completed, resumed, duration = conn.execute(
        """
        SELECT count(*) FILTER (WHERE status = 'completed'),
               count(*) FILTER (WHERE attempt > 1),
               extract(epoch FROM max(updated_at) - %s)::float
        FROM workflow_runs WHERE name = 'chaos_agent'
        """,
        (started_at,),
    ).fetchone()

    # Emails delivered to each user, counted by address: independent of the idempotency keys.
    duplicate, missing, delivered = conn.execute(
        """
        WITH per_run AS (
            SELECT r.id, count(e.id) AS emails
            FROM workflow_runs r
            LEFT JOIN sent_emails e ON e.to_address = 'user' || r.input::text || '@chaos.example'
            WHERE r.name = 'chaos_agent'
            GROUP BY r.id
        )
        SELECT count(*) FILTER (WHERE emails > 1), count(*) FILTER (WHERE emails = 0),
               coalesce(sum(emails), 0)
        FROM per_run
        """
    ).fetchone()

    calls = dict(conn.execute("SELECT kind, count(*) FROM bench_calls GROUP BY kind").fetchall())
    # Every attempt after the one that made an LLM call replayed its stored answer. A naive
    # engine without checkpoints restarts from step 1, so it would have called again each time.
    saved = conn.execute(
        """
        SELECT coalesce(sum(r.attempt - (s.output->>'attempt')::int), 0)
        FROM step_results s JOIN workflow_runs r ON r.id = s.run_id
        WHERE r.name = 'chaos_agent' AND s.step_key = ANY(%s)
        """,
        (LLM_STEPS,),
    ).fetchone()[0]

    # Latency of a run: from its first call starting to the run completing, recovery included.
    p50, p95 = conn.execute(
        """
        SELECT percentile_cont(ARRAY[0.5, 0.95]) WITHIN GROUP (ORDER BY seconds)
        FROM (
            SELECT extract(epoch FROM r.updated_at - min(c.at))::float AS seconds
            FROM workflow_runs r JOIN bench_calls c ON c.run_id = r.id
            WHERE r.name = 'chaos_agent' AND r.status = 'completed'
            GROUP BY r.id, r.updated_at
        ) latencies
        """
    ).fetchone()[0] or [None, None]

    results = conn.execute(
        "SELECT input, result FROM workflow_runs"
        " WHERE name = 'chaos_agent' AND status = 'completed'"
    ).fetchall()
    wrong = sum(1 for n, result in results if result["answer"] != expected_answer(n))

    llm_calls = calls.get("llm", 0)
    return {
        "lost runs": runs - completed,
        "duplicate emails": duplicate,
        "missing emails": missing,
        "wrong results": wrong,
        "runs resumed after a kill": resumed,
        "duration (s)": duration,
        "throughput (runs/s)": completed / duration if duration else 0,
        "p50 latency (s)": p50,
        "p95 latency (s)": p95,
        "LLM calls made": llm_calls,
        "LLM calls, naive restart": llm_calls + saved,
        "LLM calls saved": saved,
        "email sends attempted": calls.get("email", 0),
        "emails delivered": delivered,
    }


def append_results(args: argparse.Namespace, kills: int, m: dict) -> None:
    if not RESULTS.exists():
        RESULTS.write_text(
            "# Chaos benchmark results\n\n"
            "Produced by `python -m bench.chaos --runs M`: N worker processes execute M\n"
            "five-step workflows (3 fake LLM calls of 20-200 ms, 1 tool call, 1 email) while\n"
            "a random worker is SIGKILLed every few seconds and replaced. Lease 15 s,\n"
            "heartbeat 5 s, max_attempts 5. Metrics are explained in `docs/learning/S5.md`.\n\n"
            f"Machine: {platform.platform()}, Python {platform.python_version()}, "
            "Postgres 17 in Docker.\n\n"
            "| date | runs | workers | kill every (s) | kills | runs resumed | duration (s)"
            " | throughput (runs/s) | p50 latency (s) | p95 latency (s) | LLM calls"
            " | LLM calls, naive | LLM calls saved | lost runs | duplicate emails"
            " | wrong results |\n" + "|---" * 16 + "|\n"
        )
    saved_pct = 100 * m["LLM calls saved"] / m["LLM calls, naive restart"]
    row = [
        date.today().isoformat(),
        f"{args.runs:,}",
        str(args.workers),
        f"{args.kill_every:g}",
        str(kills),
        f"{m['runs resumed after a kill']:,}",
        f"{m['duration (s)']:.0f}",
        f"{m['throughput (runs/s)']:.1f}",
        f"{m['p50 latency (s)']:.2f}",
        f"{m['p95 latency (s)']:.2f}",
        f"{m['LLM calls made']:,}",
        f"{m['LLM calls, naive restart']:,}",
        f"{m['LLM calls saved']:,} ({saved_pct:.1f}%)",
        str(m["lost runs"]),
        str(m["duplicate emails"]),
        str(m["wrong results"]),
    ]
    with RESULTS.open("a") as f:
        f.write("| " + " | ".join(row) + " |\n")


def main() -> None:
    parser = argparse.ArgumentParser(description="Kill workers at random; check nothing breaks.")
    parser.add_argument("--runs", type=int, default=2000, help="workflows to run (M)")
    parser.add_argument("--workers", type=int, default=4, help="worker processes (N)")
    parser.add_argument("--kill-every", type=float, default=3.0, help="seconds between kills")
    args = parser.parse_args()

    with connect() as conn:
        print(f"enqueuing {args.runs} runs ...")
        prepare(conn, args.runs)
        started_at = conn.execute("SELECT now()").fetchone()[0]
        kills, unexpected_exits = run_chaos(conn, args)
        m = measure(conn, args.runs, started_at)

    print(f"\nkills: {kills}, unexpected worker exits: {unexpected_exits}")
    for name, value in m.items():
        print(f"{name:>28}: {value:,.2f}" if isinstance(value, float) else f"{name:>28}: {value:,}")

    invariants = {
        "0 lost runs (every run completed)": m["lost runs"] == 0,
        "0 duplicate emails": m["duplicate emails"] == 0,
        "every run sent its email": m["missing emails"] == 0,
        "every result correct": m["wrong results"] == 0,
    }
    print()
    for name, ok in invariants.items():
        print(f"{'PASS' if ok else 'FAIL'}  {name}")
    if m["lost runs"] == 0:  # a partial run is not a benchmark result
        append_results(args, kills, m)
        print(f"\nrow appended to {RESULTS.relative_to(REPO)}")
    if not all(invariants.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
