"""The core engine: @workflow, start_workflow, claim_run, WorkflowContext, execute_run,
send_signal."""

import json
import random
import threading
import traceback
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg

# How long a claim stays valid without a heartbeat. After that, another worker may take the run.
LEASE_DURATION = timedelta(seconds=15)

# Retries: a failed run waits about 1 s, 2 s, 4 s, ... (at most 10 min) before its next attempt.
DEFAULT_MAX_ATTEMPTS = 5
RETRY_BASE_SECONDS = 1.0
RETRY_CAP_SECONDS = 600.0

# Workflow name -> function. Filled by @workflow when a module defining workflows is imported.
WORKFLOWS: dict[str, Callable[["WorkflowContext", Any], Any]] = {}


class LeaseLostError(Exception):
    """This worker no longer owns the run: another worker claimed it after the lease expired."""


class Suspended(BaseException):
    """Raised by ctx.sleep and ctx.wait_for_signal after they parked the run. Not an error:
    execute_run stops, and a worker resumes the run later. A BaseException, so that a
    workflow's `except Exception` cannot swallow it."""


@dataclass(frozen=True)
class ClaimedRun:
    """A run this worker holds. (worker_id, attempt) is the fencing token for every write."""

    run_id: uuid.UUID
    worker_id: str
    attempt: int
    max_attempts: int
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


def start_workflow(
    conn: psycopg.Connection, name: str, input: Any, max_attempts: int = DEFAULT_MAX_ATTEMPTS
) -> uuid.UUID:
    """Create a pending run of the workflow `name` and return its id."""
    if name not in WORKFLOWS:
        raise ValueError(f"unknown workflow {name!r}")
    row = conn.execute(
        """
        INSERT INTO workflow_runs (name, input, max_attempts) VALUES (%s, %s::jsonb, %s)
        RETURNING id
        """,
        (name, _to_json(input, "workflow input"), max_attempts),
    ).fetchone()
    return row[0]


def retry_delay(attempt: int) -> timedelta:
    """How long to wait after failed attempt number `attempt` (1, 2, ...) before the next one.

    Exponential backoff: the ceiling doubles each attempt (1 s, 2 s, 4 s, ...) up to
    RETRY_CAP_SECONDS. Jitter: the actual wait is a random 50-100% of the ceiling, so runs
    that failed together (say, an API was down) do not all retry in the same instant.
    """
    ceiling = min(RETRY_CAP_SECONDS, RETRY_BASE_SECONDS * 2 ** (attempt - 1))
    return timedelta(seconds=ceiling * random.uniform(0.5, 1.0))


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
        RETURNING id, attempt, max_attempts, name, input
        """,
        # Only runs this process can execute: a worker must not claim, then fail, a run
        # whose workflow it never imported.
        {"worker": worker_id, "lease": LEASE_DURATION, "names": list(WORKFLOWS)},
    ).fetchone()
    if row is None:
        return None
    run_id, attempt, max_attempts, name, input = row
    return ClaimedRun(run_id, worker_id, attempt, max_attempts, name, input)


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

    def idempotency_key(self, step_key: str) -> str:
        """The same text every time step `step_key` of this run executes, retries included.

        Pass it to the receiver of a side effect (an email or payment API) so it can drop
        the duplicate when the step runs a second time.
        """
        return f"{self.claimed.run_id}:{step_key}"

    def step(self, key: str, fn: Callable[[], Any], timeout: float | None = None) -> Any:
        """Return step `key`'s checkpointed output; the first time, call fn and checkpoint it.

        With `timeout` (seconds), a call of fn that takes longer raises TimeoutError, which
        fails the attempt like any other error.
        """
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

        output = _to_json(_call_with_timeout(fn, timeout, key), f"output of step {key!r}")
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

    def sleep(self, key: str, seconds: float) -> None:
        """Durable timer: continue only after `seconds` have passed, even across restarts.

        The wake-up time (database clock) is checkpointed as step `key` the first time.
        Until it has passed, the run is parked as 'pending' with next_run_at = wake-up time,
        and the worker moves on to other runs.
        """
        wake_at = self.step(
            key,
            lambda: self.conn.execute(
                "SELECT (now() + %s)::text", (timedelta(seconds=seconds),)
            ).fetchone()[0],
        )
        with self.conn.transaction():
            _check_lease(self.conn, self.claimed)
            parked = self.conn.execute(
                """
                UPDATE workflow_runs
                SET status = 'pending', next_run_at = %s::timestamptz,
                    max_attempts = max_attempts + 1,  -- waking up is not a failed attempt
                    lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
                WHERE id = %s AND %s::timestamptz > now()
                """,
                (wake_at, self.claimed.run_id, wake_at),
            ).rowcount
        if parked:  # 0 rows: the wake-up time has passed, so carry on
            raise Suspended

    def wait_for_signal(self, key: str, name: str) -> Any:
        """Return the payload of signal `name` sent to this run, checkpointed as step `key`.

        If the signal has not arrived yet, the run is parked as 'waiting' until send_signal
        wakes it.
        """

        def receive() -> Any:
            with self.conn.transaction():
                # The lease check locks the run row, and send_signal takes the same lock. So
                # a signal cannot arrive between "not there yet" and parking the run, which
                # would leave the run waiting forever (a lost wake-up).
                _check_lease(self.conn, self.claimed)
                row = self.conn.execute(
                    "SELECT payload FROM signals WHERE run_id = %s AND name = %s",
                    (self.claimed.run_id, name),
                ).fetchone()
                if row is None:
                    self.conn.execute(
                        """
                        UPDATE workflow_runs
                        SET status = 'waiting',
                            max_attempts = max_attempts + 1,  -- waking up is not a failed attempt
                            lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
                        WHERE id = %s
                        """,
                        (self.claimed.run_id,),
                    )
            if row is None:  # raised after the commit: raising inside would roll it back
                raise Suspended
            return row[0]

        return self.step(key, receive)


def _call_with_timeout(fn: Callable[[], Any], timeout: float | None, key: str) -> Any:
    """Call fn(); raise TimeoutError if it runs longer than `timeout` seconds."""
    if timeout is None:
        return fn()
    outcome: dict[str, Any] = {}

    def target() -> None:
        try:
            outcome["value"] = fn()
        except BaseException as e:
            outcome["error"] = e

    # shortcut: Python cannot kill a thread, so a timed-out fn keeps running in the background
    # and its result is thrown away; run steps in a subprocess if that ever matters.
    thread = threading.Thread(target=target, daemon=True)
    thread.start()
    thread.join(timeout)
    if thread.is_alive():
        raise TimeoutError(f"step {key!r} took longer than {timeout} s")
    if "error" in outcome:
        raise outcome["error"]
    return outcome["value"]


def _finish(
    conn: psycopg.Connection,
    claimed: ClaimedRun,
    status: str,
    result: str | None = None,
    error: str | None = None,
    retry_in: timedelta = timedelta(0),
) -> None:
    """Set the run's new status and drop the lease, only if we still own it."""
    # One UPDATE checks the fencing token and writes in the same atomic statement.
    cur = conn.execute(
        """
        UPDATE workflow_runs
        SET status = %s, result = %s::jsonb,
            error = COALESCE(%s, error),  -- a completed run keeps its last attempt's error
            next_run_at = now() + %s,     -- only matters for 'pending' (a retry)
            lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
        WHERE id = %s AND lease_owner = %s AND attempt = %s
        """,
        (status, result, error, retry_in, claimed.run_id, claimed.worker_id, claimed.attempt),
    )
    if cur.rowcount == 0:
        raise LeaseLostError(
            f"{claimed.worker_id} lost run {claimed.run_id} (attempt {claimed.attempt})"
        )


def execute_run(conn: psycopg.Connection, claimed: ClaimedRun) -> None:
    """Execute a claimed run, replaying checkpointed steps, until it completes or fails.

    A failed attempt goes back to 'pending' with next_run_at pushed back by retry_delay();
    the run becomes 'dead' when its last attempt fails. Raises LeaseLostError, and writes
    nothing more, if another worker took the run over.
    """
    if claimed.attempt > claimed.max_attempts:
        # The last attempt crashed or lost its lease, so it never reached the retry logic
        # below. Without this check, a run that kills its worker would be retried forever.
        _finish(
            conn,
            claimed,
            "dead",
            error=f"gave up at attempt {claimed.attempt} (max_attempts {claimed.max_attempts}):"
            " the last attempt crashed or lost its lease",
        )
        return

    # Only Exception is caught: a crash (process killed, KeyboardInterrupt) leaves the run
    # 'running' with its checkpoints, and another worker resumes it once the lease expires.
    try:
        fn = WORKFLOWS[claimed.name]
        result = _to_json(fn(WorkflowContext(conn, claimed), claimed.input), "workflow result")
    except Suspended:
        return  # parked by ctx.sleep or ctx.wait_for_signal; a worker resumes it later
    except LeaseLostError:
        raise  # not a workflow failure: the run belongs to someone else now
    except Exception:
        error = traceback.format_exc()
        if claimed.attempt >= claimed.max_attempts:
            _finish(conn, claimed, "dead", error=error)
        else:
            _finish(conn, claimed, "pending", error=error, retry_in=retry_delay(claimed.attempt))
        return
    _finish(conn, claimed, "completed", result=result)


def send_signal(
    conn: psycopg.Connection, run_id: uuid.UUID, name: str, payload: Any = None
) -> bool:
    """Deliver signal `name` with a JSON payload to a run, and wake the run if it is waiting.

    Returns False if the run already has a signal with this name: the first one wins.
    Raises LookupError if the run does not exist.
    """
    with conn.transaction():
        # The same row lock wait_for_signal holds while it checks and parks (see there).
        run = conn.execute("SELECT 1 FROM workflow_runs WHERE id = %s FOR UPDATE", (run_id,))
        if run.fetchone() is None:
            raise LookupError(f"run {run_id} does not exist")
        inserted = conn.execute(
            """
            INSERT INTO signals (run_id, name, payload) VALUES (%s, %s, %s::jsonb)
            ON CONFLICT (run_id, name) DO NOTHING
            """,
            (run_id, name, _to_json(payload, "signal payload")),
        ).rowcount
        if inserted:
            # If the run waits for a different signal, it looks, finds nothing, and parks again.
            conn.execute(
                """
                UPDATE workflow_runs SET status = 'pending', next_run_at = now(), updated_at = now()
                WHERE id = %s AND status = 'waiting'
                """,
                (run_id,),
            )
    return inserted == 1
