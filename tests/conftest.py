import pytest

from durable_engine.db import connect
from durable_engine.engine import WORKFLOWS
from durable_engine.migrate import apply_migrations


@pytest.fixture(autouse=True)
def no_gemini_key(monkeypatch):
    """Tests must never call the real Gemini API: without a key, the client refuses to start."""
    monkeypatch.delenv("GEMINI_API_KEY", raising=False)


@pytest.fixture
def conn():
    """A connection with no runs of the tests' workflows, before and after each test.

    Tests share the dev database, so only runs of the workflows the tests registered are
    deleted: your own dev data stays. Deleting afterwards too matters: a real worker that
    imports the same workflows (examples.research_agent) would otherwise pick them up.
    """
    with connect() as conn:
        apply_migrations(conn)
        delete = "DELETE FROM workflow_runs WHERE name = ANY(%s)"
        conn.execute(delete, (list(WORKFLOWS),))
        yield conn
        conn.execute(delete, (list(WORKFLOWS),))
