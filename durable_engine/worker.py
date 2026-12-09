"""A worker: claims runs and executes them, keeping each lease alive with a heartbeat thread.

Run with: python -m durable_engine.worker --id w1 --import my_app.workflows
SIGTERM or Ctrl-C: the worker finishes the run in progress, then exits.
"""

import argparse
import importlib
import logging
import signal
import threading
from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

from durable_engine.db import connect
from durable_engine.engine import (
    LEASE_DURATION,
    ClaimedRun,
    LeaseLostError,
    claim_run,
    execute_run,
)

# A third of the lease: one late or failed heartbeat still leaves time for the next one.
HEARTBEAT_EVERY = LEASE_DURATION / 3
IDLE_POLL_SECONDS = 0.5

log = logging.getLogger("durable_engine.worker")


@contextmanager
def heartbeat(conn: psycopg.Connection, claimed: ClaimedRun) -> Iterator[None]:
    """Extend the lease of `claimed` every HEARTBEAT_EVERY until the with-block ends.

    `conn` must not be the connection the run executes on: the heartbeat runs in another
    thread and must not land inside that connection's transactions.
    """
    stop = threading.Event()

    def beat() -> None:
        while not stop.wait(HEARTBEAT_EVERY.total_seconds()):
            cur = conn.execute(
                """
                UPDATE workflow_runs SET lease_expires_at = now() + %s, updated_at = now()
                WHERE id = %s AND lease_owner = %s AND attempt = %s
                """,
                (LEASE_DURATION, claimed.run_id, claimed.worker_id, claimed.attempt),
            )
            if cur.rowcount == 0:
                # Finished, or taken over. If taken over, the next fenced write in the
                # main thread raises LeaseLostError.
                log.info("heartbeat stopped: run %s is no longer ours", claimed.run_id)
                return

    thread = threading.Thread(target=beat, name=f"heartbeat-{claimed.run_id}", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()


def run_worker(worker_id: str, stop: threading.Event) -> None:
    """Claim and execute runs until `stop` is set. A run in progress is always finished first."""
    with connect() as conn, connect() as heartbeat_conn:
        while not stop.is_set():
            claimed = claim_run(conn, worker_id)
            if claimed is None:
                stop.wait(IDLE_POLL_SECONDS)
                continue
            log.info("%s claimed run %s (attempt %s)", worker_id, claimed.run_id, claimed.attempt)
            try:
                with heartbeat(heartbeat_conn, claimed):
                    execute_run(conn, claimed)
            except LeaseLostError as e:
                log.warning("%s; another worker owns it now", e)


def main() -> None:
    parser = argparse.ArgumentParser(description="Claim and execute workflow runs.")
    parser.add_argument("--id", required=True, help="unique worker id, stored as lease_owner")
    parser.add_argument(
        "--import",
        dest="modules",
        action="append",
        default=[],
        metavar="MODULE",
        help="module that defines @workflow functions (repeat for several)",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    for module in args.modules:
        importlib.import_module(module)

    stop = threading.Event()

    def request_stop(signum: int, _frame: object) -> None:
        log.info("%s: finishing the current run, then exiting", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    run_worker(args.id, stop)


if __name__ == "__main__":
    main()
