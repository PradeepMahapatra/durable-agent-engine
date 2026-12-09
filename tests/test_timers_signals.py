import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from durable_engine.engine import claim_run, execute_run, send_signal, start_workflow, workflow

REPO = Path(__file__).resolve().parent.parent


@workflow
def nap(ctx, seconds):
    before = ctx.step("before", lambda: os.getpid())
    ctx.sleep("nap", seconds)
    after = ctx.step("after", lambda: os.getpid())
    return [before, after]


@workflow
def approval(ctx, draft):
    decision = ctx.wait_for_signal("approval", "approve")
    return {"draft": draft, "decision": decision}


def fetch_run(conn, run_id):
    return conn.execute(
        "SELECT status, attempt, max_attempts, result FROM workflow_runs WHERE id = %s", (run_id,)
    ).fetchone()


def run_next(conn, worker_id="A"):
    claimed = claim_run(conn, worker_id)
    assert claimed is not None
    execute_run(conn, claimed)


def wait_until(condition, timeout=30.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def start_worker(worker_id):
    return subprocess.Popen(
        [sys.executable, "-m", "durable_engine.worker", "--id", worker_id]
        + ["--import", "tests.test_timers_signals"],
        cwd=REPO,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def stop(worker):
    worker.terminate()
    worker.wait(timeout=20)


def test_sleep_survives_a_worker_restart(conn):
    run_id = start_workflow(conn, "nap", 2)

    def parked():
        status = fetch_run(conn, run_id)[0]
        slept = conn.execute(
            "SELECT 1 FROM step_results WHERE run_id = %s AND step_key = 'nap'", (run_id,)
        ).fetchone()
        return status == "pending" and slept is not None

    worker_a = start_worker("sleep-A")
    try:
        wait_until(parked)
    finally:
        stop(worker_a)

    # Worker A is gone. Only the database remembers the timer.
    worker_b = start_worker("sleep-B")
    try:
        wait_until(lambda: fetch_run(conn, run_id)[0] == "completed")
    finally:
        stop(worker_b)

    status, attempt, max_attempts, (before, after) = fetch_run(conn, run_id)
    assert (before, after) == (worker_a.pid, worker_b.pid)  # "before" ran on A only
    assert (attempt, max_attempts) == (2, 6)  # parking gave its attempt back
    woke_after_timer = conn.execute(
        """
        SELECT r.updated_at >= (s.output #>> '{}')::timestamptz
        FROM workflow_runs r JOIN step_results s ON s.run_id = r.id AND s.step_key = 'nap'
        WHERE r.id = %s
        """,
        (run_id,),
    ).fetchone()[0]
    assert woke_after_timer


def test_signal_after_the_wait_wakes_the_run(conn):
    run_id = start_workflow(conn, "approval", "v1")
    run_next(conn)
    assert fetch_run(conn, run_id)[0] == "waiting"
    assert claim_run(conn, "A") is None  # a waiting run is never claimed

    assert send_signal(conn, run_id, "approve", {"by": "ada"})
    assert fetch_run(conn, run_id)[0] == "pending"
    run_next(conn)

    assert fetch_run(conn, run_id) == (
        "completed",
        2,
        6,
        {"draft": "v1", "decision": {"by": "ada"}},
    )


def test_signal_before_the_wait_is_kept(conn):
    run_id = start_workflow(conn, "approval", "v1")
    assert send_signal(conn, run_id, "approve", "yes")
    run_next(conn)  # finds the signal at once: no waiting
    assert fetch_run(conn, run_id) == ("completed", 1, 5, {"draft": "v1", "decision": "yes"})


def test_first_signal_with_a_name_wins(conn):
    run_id = start_workflow(conn, "approval", "v1")
    assert send_signal(conn, run_id, "approve", "first")
    assert not send_signal(conn, run_id, "approve", "second")
    run_next(conn)
    assert fetch_run(conn, run_id)[3]["decision"] == "first"


def test_signal_to_a_missing_run(conn):
    with pytest.raises(LookupError):
        send_signal(conn, uuid.uuid4(), "approve")
