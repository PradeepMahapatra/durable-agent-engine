import pytest

from durable_engine.db import connect
from durable_engine.engine import WORKFLOWS
from durable_engine.migrate import apply_migrations


@pytest.fixture
def conn():
    """A connection with no runs left over from earlier tests.

    Tests share the dev database, so only runs of the workflows the tests registered are
    deleted: your own dev data stays.
    """
    with connect() as conn:
        apply_migrations(conn)
        conn.execute("DELETE FROM workflow_runs WHERE name = ANY(%s)", (list(WORKFLOWS),))
        yield conn
