from durable_engine.db import connect
from durable_engine.migrate import apply_migrations


def test_schema_is_applied():
    with connect() as conn:
        apply_migrations(conn)  # no-op if already applied
        assert apply_migrations(conn) == []  # a second run must apply nothing
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
        ).fetchall()

    tables = {row[0] for row in rows}
    assert {"workflow_runs", "step_results"} <= tables
