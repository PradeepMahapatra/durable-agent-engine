"""Dead-letter queue: runs that used up all their attempts.

python -m durable_engine.deadletter list
python -m durable_engine.deadletter requeue <run_id>
"""

import argparse
import uuid

import psycopg

from durable_engine.db import connect
from durable_engine.engine import DEFAULT_MAX_ATTEMPTS


def list_dead(conn: psycopg.Connection) -> list[tuple]:
    """Return (id, name, attempt, updated_at, error) of every dead run, oldest first."""
    return conn.execute(
        """
        SELECT id, name, attempt, updated_at, error FROM workflow_runs
        WHERE status = 'dead' ORDER BY updated_at
        """
    ).fetchall()


def requeue(conn: psycopg.Connection, run_id: uuid.UUID) -> bool:
    """Give a dead run DEFAULT_MAX_ATTEMPTS new attempts, starting now. False if it is not dead.

    Its finished steps stay checkpointed, so it resumes after the last one. `attempt` is not
    reset: it is the fencing token and must only grow, so max_attempts is raised instead.
    """
    cur = conn.execute(
        """
        UPDATE workflow_runs
        SET status = 'pending', next_run_at = now(), max_attempts = attempt + %s,
            updated_at = now()
        WHERE id = %s AND status = 'dead'
        """,
        (DEFAULT_MAX_ATTEMPTS, run_id),
    )
    return cur.rowcount == 1


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="List or requeue dead workflow runs.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("list", help="show dead runs and their last error")
    requeue_parser = commands.add_parser("requeue", help="retry a dead run from its last step")
    requeue_parser.add_argument("run_id", type=uuid.UUID)
    args = parser.parse_args(argv)

    with connect() as conn:
        if args.command == "list":
            rows = list_dead(conn)
            for run_id, name, attempt, updated_at, error in rows:
                last_line = error.strip().splitlines()[-1] if error else ""
                print(f"{run_id}  {name}  attempts={attempt}  died={updated_at:%F %T}  {last_line}")
            if not rows:
                print("no dead runs")
        elif requeue(conn, args.run_id):
            print(f"requeued {args.run_id}")
        else:
            raise SystemExit(f"run {args.run_id} is not dead, or does not exist")


if __name__ == "__main__":
    main()
