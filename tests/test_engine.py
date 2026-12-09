import pytest

from durable_engine.engine import claim_run, execute_run, start_workflow, workflow

calls: list[str] = []  # names of the step functions that really ran
crash = {"after_step_2": False}


class Crash(BaseException):
    """Stands in for the process dying. execute_run catches only Exception, so this escapes
    and leaves the run half-done in the database, like a kill -9 would."""


def track(name, value):
    calls.append(name)
    return value


@workflow
def four_steps(ctx, n):
    a = ctx.step("one", lambda: track("one", n + 1))
    b = ctx.step("two", lambda: track("two", a * 2))
    if crash["after_step_2"]:
        raise Crash
    c = ctx.step("three", lambda: track("three", b + 3))
    return ctx.step("four", lambda: track("four", a + b + c))


@workflow
def same_key_twice(ctx, _):
    ctx.step("x", lambda: 1)
    ctx.step("x", lambda: 2)


@workflow
def returns_a_set(ctx, _):
    ctx.step("bad", lambda: {1, 2})


@pytest.fixture(autouse=True)
def reset():
    calls.clear()
    crash["after_step_2"] = False


def run_once(conn, run_id):
    """Claim run_id and execute it, as a worker would."""
    claimed = claim_run(conn, "test-worker")
    assert claimed is not None and claimed.run_id == run_id
    execute_run(conn, claimed)


def fetch_run(conn, run_id):
    return conn.execute(
        "SELECT status, result, error FROM workflow_runs WHERE id = %s", (run_id,)
    ).fetchone()


def step_keys(conn, run_id):
    rows = conn.execute("SELECT step_key FROM step_results WHERE run_id = %s", (run_id,))
    return {row[0] for row in rows}


def test_four_step_workflow_completes(conn):
    run_id = start_workflow(conn, "four_steps", 1)
    run_once(conn, run_id)

    # n=1: a=2, b=4, c=7, result=13
    assert fetch_run(conn, run_id) == ("completed", 13, None)
    assert calls == ["one", "two", "three", "four"]
    assert step_keys(conn, run_id) == {"one", "two", "three", "four"}


def test_crash_after_step_2_resumes_without_rerunning_steps(conn):
    run_id = start_workflow(conn, "four_steps", 1)

    crash["after_step_2"] = True
    with pytest.raises(Crash):
        run_once(conn, run_id)
    assert calls == ["one", "two"]
    assert fetch_run(conn, run_id)[0] == "running"  # left behind, like after a real crash
    assert step_keys(conn, run_id) == {"one", "two"}

    # The crashed process still holds the lease. Expire it instead of waiting 15 s.
    conn.execute(
        "UPDATE workflow_runs SET lease_expires_at = now() - interval '1 second' WHERE id = %s",
        (run_id,),
    )
    crash["after_step_2"] = False
    run_once(conn, run_id)

    # Steps one and two were replayed from step_results, not executed again.
    assert calls == ["one", "two", "three", "four"]
    assert fetch_run(conn, run_id) == ("completed", 13, None)


def test_duplicate_step_key_fails_the_run(conn):
    run_id = start_workflow(conn, "same_key_twice", None, max_attempts=1)
    run_once(conn, run_id)

    status, _, error = fetch_run(conn, run_id)
    assert status == "dead"
    assert "step key 'x' was used twice" in error


def test_non_json_output_fails_the_run_and_is_not_stored(conn):
    run_id = start_workflow(conn, "returns_a_set", None, max_attempts=1)
    run_once(conn, run_id)

    status, _, error = fetch_run(conn, run_id)
    assert status == "dead"
    assert "output of step 'bad' must be JSON-serializable, got set" in error
    assert step_keys(conn, run_id) == set()


def test_unknown_workflow_is_rejected(conn):
    with pytest.raises(ValueError, match="unknown workflow"):
        start_workflow(conn, "no_such_workflow", None)
