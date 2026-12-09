-- 004_timers_signals.sql: durable timers and signals.
-- A sleeping run is 'pending' with next_run_at in the future, like a retry. A run waiting
-- for a signal is 'waiting': never claimed until send_signal sets it back to 'pending'.

ALTER TABLE workflow_runs DROP CONSTRAINT workflow_runs_status_check;
ALTER TABLE workflow_runs ADD CONSTRAINT workflow_runs_status_check
    CHECK (status IN ('pending', 'running', 'waiting', 'completed', 'dead'));

CREATE TABLE signals (
    run_id     uuid        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    name       text        NOT NULL,
    payload    jsonb       NOT NULL,          -- JSON null when the sender gave none
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, name)                -- one signal per name per run; repeats are ignored
);
