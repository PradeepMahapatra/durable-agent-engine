import time

import pytest

from durable_engine import deadletter
from durable_engine.engine import claim_run, execute_run, retry_delay, start_workflow, workflow
from durable_engine.fake_email import send_email

broken = {"yes": True}
crash = {"after_send": False}
sends: list[str] = []  # one entry each time the send step's function really runs


class Crash(BaseException):
    """Stands in for the worker process dying (see test_engine.py)."""


@workflow
def flaky(ctx, _):
    def work():
        if broken["yes"]:
            raise RuntimeError("boom")
        return "ok"

    return ctx.step("work", work)


@workflow
def kills_its_worker(ctx, _):
    raise Crash


@workflow
def welcome(ctx, to):
    def send():
        sends.append(to)
        email_id = send_email(to, "Welcome", "Hello!", ctx.idempotency_key("send-welcome"))
        if crash["after_send"]:
            raise Crash  # the email is out, but the step is never recorded
        return email_id

    return ctx.step("send-welcome", send)


@workflow
def sleepy(ctx, seconds):
    return ctx.step("sleep", lambda: time.sleep(seconds) or "done", timeout=0.2)


@pytest.fixture(autouse=True)
def reset():
    broken["yes"] = True
    crash["after_send"] = False
    sends.clear()


def fetch_run(conn, run_id):
    return conn.execute(
        "SELECT status, attempt, result, error FROM workflow_runs WHERE id = %s", (run_id,)
    ).fetchone()


def run_next(conn, worker_id="A"):
    claimed = claim_run(conn, worker_id)
    assert claimed is not None
    execute_run(conn, claimed)


def make_due(conn, run_id):
    """Skip the rest of the backoff wait."""
    conn.execute("UPDATE workflow_runs SET next_run_at = now() WHERE id = %s", (run_id,))


def expire_lease(conn, run_id):
    conn.execute(
        "UPDATE workflow_runs SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (run_id,),
    )


@pytest.mark.parametrize(
    ("attempt", "low", "high"),
    [(1, 0.5, 1), (2, 1, 2), (3, 2, 4), (4, 4, 8), (30, 300, 600)],  # 30: capped at 10 min
)
def test_retry_delay_doubles_with_jitter(attempt, low, high):
    delays = [retry_delay(attempt).total_seconds() for _ in range(200)]
    assert all(low <= d <= high for d in delays)
    assert len(set(delays)) > 1  # jitter: not the same every time


def test_failed_run_is_retried_after_its_backoff(conn):
    run_id = start_workflow(conn, "flaky", None)
    run_next(conn)

    status, wait = conn.execute(
        "SELECT status, extract(epoch FROM next_run_at - now())::float FROM workflow_runs"
        " WHERE id = %s",
        (run_id,),
    ).fetchone()
    assert status == "pending"
    assert 0.4 < wait <= 1.0  # attempt 1 failed: wait 0.5-1 s
    assert claim_run(conn, "A") is None  # not due yet

    time.sleep(1.05)
    claimed = claim_run(conn, "A")
    assert (claimed.run_id, claimed.attempt) == (run_id, 2)


def test_run_goes_dead_after_max_attempts(conn):
    run_id = start_workflow(conn, "flaky", None, max_attempts=3)
    for expected in ["pending", "pending", "dead"]:
        make_due(conn, run_id)
        run_next(conn)
        assert fetch_run(conn, run_id)[0] == expected

    status, attempt, _, error = fetch_run(conn, run_id)
    assert (status, attempt) == ("dead", 3)
    assert "RuntimeError: boom" in error
    make_due(conn, run_id)
    assert claim_run(conn, "A") is None  # dead runs are never claimed


def test_run_that_keeps_crashing_its_worker_goes_dead(conn):
    run_id = start_workflow(conn, "kills_its_worker", None, max_attempts=1)
    with pytest.raises(Crash):
        run_next(conn, "A")
    expire_lease(conn, run_id)
    run_next(conn, "B")  # attempt 2 of max 1: given up without running the workflow

    status, attempt, _, error = fetch_run(conn, run_id)
    assert (status, attempt) == ("dead", 2)
    assert "crashed or lost its lease" in error


def test_requeue_gives_a_dead_run_new_attempts(conn, capsys):
    run_id = start_workflow(conn, "flaky", None, max_attempts=1)
    run_next(conn)
    assert fetch_run(conn, run_id)[0] == "dead"

    deadletter.main(["list"])
    listed = capsys.readouterr().out
    assert str(run_id) in listed and "RuntimeError: boom" in listed

    broken["yes"] = False  # the bug is fixed
    deadletter.main(["requeue", str(run_id)])
    run_next(conn)
    assert fetch_run(conn, run_id)[:3] == ("completed", 2, "ok")

    with pytest.raises(SystemExit, match="is not dead"):
        deadletter.main(["requeue", str(run_id)])


def test_crash_between_sending_email_and_recording_step_sends_one_email(conn):
    to = "ada@example.com"
    run_id = start_workflow(conn, "welcome", to)

    crash["after_send"] = True
    with pytest.raises(Crash):
        run_next(conn, "A")
    crash["after_send"] = False
    assert (
        conn.execute("SELECT count(*) FROM step_results WHERE run_id = %s", (run_id,)).fetchone()[0]
        == 0
    )

    expire_lease(conn, run_id)
    run_next(conn, "B")

    emails = conn.execute(  # every email this run sent, whatever its key
        "SELECT id FROM sent_emails WHERE idempotency_key LIKE %s", (f"{run_id}:%",)
    ).fetchall()
    assert sends == [to, to]  # at-least-once execution: the step ran twice
    assert len(emails) == 1  # idempotent receiver: one email
    assert fetch_run(conn, run_id)[:3] == ("completed", 2, emails[0][0])


def test_step_timeout(conn):
    slow = start_workflow(conn, "sleepy", 1, max_attempts=1)  # sleeps 1 s, timeout 0.2 s
    run_next(conn)
    status, _, _, error = fetch_run(conn, slow)
    assert status == "dead"
    assert "TimeoutError: step 'sleep' took longer than 0.2 s" in error

    fast = start_workflow(conn, "sleepy", 0, max_attempts=1)
    run_next(conn)
    assert fetch_run(conn, fast)[:3] == ("completed", 1, "done")
