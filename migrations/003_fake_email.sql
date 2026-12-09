-- 003_fake_email.sql: a stand-in for an external email API (durable_engine.fake_email),
-- so tests can count what was really "sent".
CREATE TABLE sent_emails (
    id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    idempotency_key text        NOT NULL UNIQUE,  -- a second send with the same key is dropped
    to_address      text        NOT NULL,
    subject         text        NOT NULL,
    body            text        NOT NULL,
    sent_at         timestamptz NOT NULL DEFAULT now()
);
