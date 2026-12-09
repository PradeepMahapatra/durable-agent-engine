"""Apply the SQL files in migrations/ in filename order, each one exactly once.

Run with: python -m durable_engine.migrate
"""

from pathlib import Path

import psycopg

from durable_engine.db import connect

# shortcut: assumes a source checkout (editable install); move the SQL into the
# package if the engine is ever shipped as a wheel.
MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"


def apply_migrations(conn: psycopg.Connection) -> list[str]:
    """Apply every migration not yet recorded in schema_migrations. Return their names."""
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_migrations (
            filename   text        PRIMARY KEY,
            applied_at timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    done = {row[0] for row in conn.execute("SELECT filename FROM schema_migrations")}

    applied = []
    for path in sorted(MIGRATIONS_DIR.glob("*.sql")):
        if path.name in done:
            continue
        # One transaction per file: Postgres DDL is transactional, so a failing
        # file leaves no half-created tables and is not marked as applied.
        with conn.transaction():
            conn.execute(path.read_text())
            conn.execute("INSERT INTO schema_migrations (filename) VALUES (%s)", (path.name,))
        applied.append(path.name)
    return applied


if __name__ == "__main__":
    with connect() as conn:
        applied = apply_migrations(conn)
    print(f"applied: {', '.join(applied)}" if applied else "nothing to apply")
