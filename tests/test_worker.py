import signal
import subprocess
import sys
import threading
import time
from datetime import timedelta
from pathlib import Path

import pytest

from durable_engine import worker
from durable_engine.db import connect
from durable_engine.engine import (
    LeaseLostError,
    claim_run,
    execute_run,
    start_workflow,
    workflow,
)
from durable_engine.worker import heartbeat, run_worker

executions: list[tuple[int, str]] = []  # (input, worker), one entry per real step execution
calls: list[str] = []  # names of the step functions of `resumable` that really ran
crash = {"after_step_2": False}


class Crash(BaseException):
    """Stands in for the worker process dying (see test_engine.py)."""


def record_execution(n):
    time.sleep(0.005)  # make runs overlap, so the four workers really compete
    executions.append((n, threading.current_thread().name))  # append is atomic under the GIL
    return n * 2


def track(name, value):
    calls.append(name)
    return value


@workflow
def count_once(ctx, n):
    return ctx.step("work", lambda: record_execution(n))


@workflow
def one_step(ctx, _):
    return ctx.step("write", lambda: "done")


@workflow
def no_steps(ctx, x):
    return x


@workflow
def always_fails(ctx, _):
    raise RuntimeError("boom")


@workflow
def resumable(ctx, n):
    a = ctx.step("one", lambda: track("one", n + 1))
    b = ctx.step("two", lambda: track("two", a * 2))
    if crash["after_step_2"]:
        raise Crash
    c = ctx.step("three", lambda: track("three", b + 3))
    return ctx.step("four", lambda: track("four", a + b + c))


@workflow
def slow(ctx, _):
    return ctx.step("sleep", lambda: time.sleep(1) or "slept")


@pytest.fixture(autouse=True)
def reset():
    executions.clear()
    calls.clear()
    crash["after_step_2"] = False


def fetch_run(conn, run_id):
    return conn.execute(
        "SELECT status, lease_owner, attempt FROM workflow_runs WHERE id = %s", (run_id,)
    ).fetchone()


def expire_lease(conn, run_id):
    """Make the lease run out now, instead of waiting 15 s."""
    conn.execute(
        "UPDATE workflow_runs SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (run_id,),
    )


def wait_until(condition, timeout=30.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def test_four_workers_run_200_workflows_exactly_once(conn):
    for n in range(200):
        start_workflow(conn, "count_once", n)

    stop = threading.Event()
    threads = [
        threading.Thread(target=run_worker, args=(f"w{i}", stop), name=f"w{i}") for i in range(1, 5)
    ]
    for t in threads:
        t.start()

    def completed():
        return conn.execute(
            "SELECT count(*) FROM workflow_runs WHERE name = 'count_once' AND status = 'completed'"
        ).fetchone()[0]

    try:
        wait_until(lambda: completed() == 200, timeout=60)
    finally:
        stop.set()
        for t in threads:
            t.join()

    # Every workflow's step ran exactly once, and all four workers took part.
    assert sorted(n for n, _ in executions) == list(range(200))
    assert {w for _, w in executions} == {"w1", "w2", "w3", "w4"}
    # Every run was claimed exactly once and finished with its own result.
    rows = conn.execute(
        "SELECT input, result, attempt, lease_owner FROM workflow_runs WHERE name = 'count_once'"
    ).fetchall()
    assert len(rows) == 200
    assert all(
        result == n * 2 and attempt == 1 and owner is None for n, result, attempt, owner in rows
    )


# Each workflow makes a different fenced write first: a step, the completion, the failure.
@pytest.mark.parametrize("name", ["one_step", "no_steps", "always_fails"])
def test_worker_whose_lease_was_stolen_cannot_write(conn, name):
    run_id = start_workflow(conn, name, None)
    a = claim_run(conn, "A")
    expire_lease(conn, run_id)  # A stalls (say, a long GC pause) past the end of its lease
    b = claim_run(conn, "B")
    assert a.run_id == b.run_id == run_id
    assert b.attempt == a.attempt + 1

    with pytest.raises(LeaseLostError):
        execute_run(conn, a)

    assert fetch_run(conn, run_id) == ("running", "B", b.attempt)
    assert (
        conn.execute("SELECT count(*) FROM step_results WHERE run_id = %s", (run_id,)).fetchone()[0]
        == 0
    )


def test_run_of_dead_worker_is_resumed_by_another_worker(conn):
    run_id = start_workflow(conn, "resumable", 1)
    a = claim_run(conn, "A")
    crash["after_step_2"] = True
    with pytest.raises(Crash):
        execute_run(conn, a)  # worker A dies after step 2; nobody renews its lease now
    crash["after_step_2"] = False

    assert claim_run(conn, "B") is None  # the lease is still valid: B must not take the run
    expire_lease(conn, run_id)
    b = claim_run(conn, "B")
    execute_run(conn, b)

    # Steps one and two ran once (on A); B replayed them and executed only three and four.
    assert calls == ["one", "two", "three", "four"]
    assert fetch_run(conn, run_id) == ("completed", None, 2)


def test_heartbeat_extends_the_lease(conn, monkeypatch):
    monkeypatch.setattr(worker, "HEARTBEAT_EVERY", timedelta(seconds=0.05))
    run_id = start_workflow(conn, "no_steps", None)
    claimed = claim_run(conn, "A")

    def lease_end():
        return conn.execute(
            "SELECT lease_expires_at FROM workflow_runs WHERE id = %s", (run_id,)
        ).fetchone()[0]

    before = lease_end()
    with connect() as heartbeat_conn, heartbeat(heartbeat_conn, claimed):
        time.sleep(0.3)
    assert lease_end() > before


def test_sigterm_finishes_the_current_run_then_exits(conn):
    run_id = start_workflow(conn, "slow", None)
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "durable_engine.worker",
            "--id",
            "sig",
            "--import",
            "tests.test_worker",
        ],
        cwd=Path(__file__).parent.parent,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        wait_until(lambda: fetch_run(conn, run_id)[0] == "running")  # mid-step, sleeping
        proc.send_signal(signal.SIGTERM)
        output, _ = proc.communicate(timeout=20)
    finally:
        proc.kill()

    assert proc.returncode == 0, output
    assert fetch_run(conn, run_id) == ("completed", None, 1)
