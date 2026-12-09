"""The core single-process engine: @workflow, start_workflow, WorkflowContext.step, run_once."""

import json
import traceback
import uuid
from collections.abc import Callable
from typing import Any

import psycopg

# Workflow name -> function. Filled by @workflow when a module defining workflows is imported.
WORKFLOWS: dict[str, Callable[["WorkflowContext", Any], Any]] = {}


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


class WorkflowContext:
    """Passed to a workflow as `ctx`. One context per execution of the workflow function."""

    def __init__(self, conn: psycopg.Connection, run_id: uuid.UUID):
        self.conn = conn
        self.run_id = run_id
        self.keys_used: set[str] = set()

    def step(self, key: str, fn: Callable[[], Any]) -> Any:
        """Return step `key`'s checkpointed output; the first time, call fn and checkpoint it."""
        if key in self.keys_used:
            raise ValueError(f"step key {key!r} was used twice in run {self.run_id}")
        self.keys_used.add(key)

        row = self.conn.execute(
            "SELECT output FROM step_results WHERE run_id = %s AND step_key = %s",
            (self.run_id, key),
        ).fetchone()
        if row is not None:
            return row[0]  # replay: fn is not called again

        output = _to_json(fn(), f"output of step {key!r}")
        # One row holds both "step finished" and its output, so this single INSERT is one
        # atomic transaction: there is never a finished step without its output.
        self.conn.execute(
            "INSERT INTO step_results (run_id, step_key, output) VALUES (%s, %s, %s::jsonb)",
            (self.run_id, key, output),
        )
        # Return the value as stored, not fn's raw value: JSON turns tuples into lists and
        # int dict keys into strings, and the first run must see what a replay will see.
        return json.loads(output)


def run_once(conn: psycopg.Connection, run_id: uuid.UUID) -> None:
    """Execute a run until it completes or fails, replaying any steps already checkpointed."""
    row = conn.execute(
        """
        UPDATE workflow_runs SET status = 'running', updated_at = now()
        WHERE id = %s AND status IN ('pending', 'running')
        RETURNING name, input
        """,
        (run_id,),
    ).fetchone()
    if row is None:
        raise ValueError(f"run {run_id} does not exist or has already finished")
    name, input = row

    # Only Exception is caught: a crash (process killed, KeyboardInterrupt) leaves the run
    # 'running' with its checkpoints, so it can be resumed.
    try:
        result = _to_json(WORKFLOWS[name](WorkflowContext(conn, run_id), input), "workflow result")
    except Exception:
        conn.execute(
            """
            UPDATE workflow_runs SET status = 'failed', error = %s, updated_at = now()
            WHERE id = %s
            """,
            (traceback.format_exc(), run_id),
        )
        return

    conn.execute(
        """
        UPDATE workflow_runs SET status = 'completed', result = %s::jsonb, updated_at = now()
        WHERE id = %s
        """,
        (result, run_id),
    )
