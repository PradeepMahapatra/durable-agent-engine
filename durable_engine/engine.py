"""The core engine: @workflow, start_workflow, claim_run, WorkflowContext.step, execute_run."""

import json
import traceback
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg

# How long a claim stays valid without a heartbeat. After that, another worker may take the run.
LEASE_DURATION = timedelta(seconds=15)

# Workflow name -> function. Filled by @workflow when a module defining workflows is imported.
WORKFLOWS: dict[str, Callable[["WorkflowContext", Any], Any]] = {}


class LeaseLostError(Exception):
    """This worker no longer owns the run: another worker claimed it after the lease expired."""


@dataclass(frozen=True)
class ClaimedRun:
    """A run this worker holds. (worker_id, attempt) is the fencing token for every write."""

    run_id: uuid.UUID
    worker_id: str
    attempt: int
    name: str
    input: Any


def workflow(
    fn: Callable[["WorkflowContext", Any], Any],
) -> Callable[["WorkflowContext", Any], Any]:
    """Register fn as a workflow under its function name.

    fn is called as fn(ctx, input). Determinism rule: the code between ctx.step calls must
    do the same thing every time it runs, because a resumed run executes fn again from the
    top. Time, randomness, I/O and LLM calls belong inside a step.
    """
    if fn.__name__ in WORKFLOWS:
        raise ValueError(f"workflow {fn.__name__!r} is already registered")
    WORKFLOWS[fn.__name__] = fn
    return fn


def _to_json(value: Any, what: str) -> str:
    """Return value as JSON text, or raise a TypeError that says what was wrong."""
    try:
        # allow_nan=False: Postgres jsonb rejects NaN and Infinity, so reject them here first.
        return json.dumps(value, allow_nan=False)
    except (TypeError, ValueError) as e:
        raise TypeError(f"{what} must be JSON-serializable, got {type(value).__name__}: {e}") from e


def start_workflow(conn: psycopg.Connection, name: str, input: Any) -> uuid.UUID:
    """Create a pending run of the workflow `name` and return its id."""
    if name not in WORKFLOWS:
        raise ValueError(f"unknown workflow {name!r}")
    row = conn.execute(
        "INSERT INTO workflow_runs (name, input) VALUES (%s, %s::jsonb) RETURNING id",
        (name, _to_json(input, "workflow input")),
    ).fetchone()
    return row[0]


def claim_run(conn: psycopg.Connection, worker_id: str) -> ClaimedRun | None:
    """Claim the oldest due run, or a run whose lease expired. None if there is nothing to do.

    One statement: the inner SELECT locks one claimable row (skipping rows other workers have
    locked right now), and the UPDATE takes the lease on it before the lock is released.
    """
    row = conn.execute(
        """
        UPDATE workflow_runs
        SET status = 'running',
            attempt = attempt + 1,
            lease_owner = %(worker)s,
            lease_expires_at = now() + %(lease)s,
            updated_at = now()
        WHERE id = (
            SELECT id FROM workflow_runs
            WHERE name = ANY(%(names)s)
              AND ((status = 'pending' AND next_run_at <= now())
                   OR (status = 'running' AND lease_expires_at < now()))
            ORDER BY next_run_at
            LIMIT 1
            FOR UPDATE SKIP LOCKED
        )
        RETURNING id, attempt, name, input
        """,
        # Only runs this process can execute: a worker must not claim, then fail, a run
        # whose workflow it never imported.
        {"worker": worker_id, "lease": LEASE_DURATION, "names": list(WORKFLOWS)},
    ).fetchone()
    if row is None:
        return None
    run_id, attempt, name, input = row
    return ClaimedRun(run_id, worker_id, attempt, name, input)


def _check_lease(conn: psycopg.Connection, claimed: ClaimedRun) -> None:
    """Inside a transaction: lock the run row and raise LeaseLostError if we no longer own it.

    The lock lasts until the transaction ends, so nobody can claim the run between this
    check and the write that follows it.
    """
    row = conn.execute(
        """
        SELECT 1 FROM workflow_runs
        WHERE id = %s AND lease_owner = %s AND attempt = %s
        FOR UPDATE
        """,
        (claimed.run_id, claimed.worker_id, claimed.attempt),
    ).fetchone()
    if row is None:
        raise LeaseLostError(
            f"{claimed.worker_id} lost run {claimed.run_id} (attempt {claimed.attempt})"
        )


class WorkflowContext:
    """Passed to a workflow as `ctx`. One context per execution of the workflow function."""

    def __init__(self, conn: psycopg.Connection, claimed: ClaimedRun):
        self.conn = conn
        self.claimed = claimed
        self.keys_used: set[str] = set()

    def step(self, key: str, fn: Callable[[], Any]) -> Any:
        """Return step `key`'s checkpointed output; the first time, call fn and checkpoint it."""
        run_id = self.claimed.run_id
        if key in self.keys_used:
            raise ValueError(f"step key {key!r} was used twice in run {run_id}")
        self.keys_used.add(key)

        row = self.conn.execute(
            "SELECT output FROM step_results WHERE run_id = %s AND step_key = %s",
            (run_id, key),
        ).fetchone()
        if row is not None:
            return row[0]  # replay: fn is not called again

        output = _to_json(fn(), f"output of step {key!r}")
        # Fencing check and checkpoint in one transaction: the step row (finished + output)
        # is written only if this worker still holds the run.
        with self.conn.transaction():
            _check_lease(self.conn, self.claimed)
            self.conn.execute(
                "INSERT INTO step_results (run_id, step_key, output) VALUES (%s, %s, %s::jsonb)",
                (run_id, key, output),
            )
        # Return the value as stored, not fn's raw value: JSON turns tuples into lists and
        # int dict keys into strings, and the first run must see what a replay will see.
        return json.loads(output)


def _finish(
    conn: psycopg.Connection,
    claimed: ClaimedRun,
    status: str,
    result: str | None = None,
    error: str | None = None,
) -> None:
    """Mark the run completed or failed and drop the lease, only if we still own it."""
    # One UPDATE checks the fencing token and writes in the same atomic statement.
    cur = conn.execute(
        """
        UPDATE workflow_runs
        SET status = %s, result = %s::jsonb, error = %s,
            lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
        WHERE id = %s AND lease_owner = %s AND attempt = %s
        """,
        (status, result, error, claimed.run_id, claimed.worker_id, claimed.attempt),
    )
    if cur.rowcount == 0:
        raise LeaseLostError(
            f"{claimed.worker_id} lost run {claimed.run_id} (attempt {claimed.attempt})"
        )


def execute_run(conn: psycopg.Connection, claimed: ClaimedRun) -> None:
    """Execute a claimed run until it completes or fails, replaying checkpointed steps.

    Raises LeaseLostError, and writes nothing more, if another worker took the run over.
    """
    # Only Exception is caught: a crash (process killed, KeyboardInterrupt) leaves the run
    # 'running' with its checkpoints, and another worker resumes it once the lease expires.
    try:
        fn = WORKFLOWS[claimed.name]
        result = _to_json(fn(WorkflowContext(conn, claimed), claimed.input), "workflow result")
    except LeaseLostError:
        raise  # not a workflow failure: the run belongs to someone else now
    except Exception:
        _finish(conn, claimed, "failed", error=traceback.format_exc())
        return
    _finish(conn, claimed, "completed", result=result)
