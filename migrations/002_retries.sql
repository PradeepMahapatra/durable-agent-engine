-- 002_retries.sql: a failed run is retried with backoff; after max_attempts attempts it is 'dead'.

ALTER TABLE workflow_runs
    ADD COLUMN max_attempts integer NOT NULL DEFAULT 5 CHECK (max_attempts >= 1);

-- 'failed' is replaced by 'dead' (all attempts used up). Old rows move over first, after
-- the old CHECK is gone and before the new one exists.
ALTER TABLE workflow_runs DROP CONSTRAINT workflow_runs_status_check;
UPDATE workflow_runs SET status = 'dead', updated_at = now() WHERE status = 'failed';
ALTER TABLE workflow_runs ADD CONSTRAINT workflow_runs_status_check
    CHECK (status IN ('pending', 'running', 'completed', 'dead'));
