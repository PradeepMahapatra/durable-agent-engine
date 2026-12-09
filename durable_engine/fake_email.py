"""A fake email service with an idempotent API, backed by the sent_emails table.

It stands in for a real provider that accepts an idempotency key: the first request with a
key sends the email, and every later request with the same key sends nothing and returns
the first email's id.
"""

from durable_engine.db import connect


def send_email(to: str, subject: str, body: str, idempotency_key: str) -> int:
    """'Send' an email and return its id. Repeating a call with the same key sends nothing."""
    # Its own connection: this is another system, not part of the workflow's database work.
    with connect() as conn:
        row = conn.execute(
            """
            INSERT INTO sent_emails (idempotency_key, to_address, subject, body)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (idempotency_key) DO NOTHING
            RETURNING id
            """,
            (idempotency_key, to, subject, body),
        ).fetchone()
        if row is None:  # sent before: report the original email
            row = conn.execute(
                "SELECT id FROM sent_emails WHERE idempotency_key = %s", (idempotency_key,)
            ).fetchone()
        return row[0]
