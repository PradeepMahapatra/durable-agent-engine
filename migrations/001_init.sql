-- 001_init.sql: the two core tables of the engine.
-- All times are timestamptz and come from the database clock (now()), never a worker's clock.

-- One row per workflow execution ("run").
CREATE TABLE workflow_runs (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    name             text        NOT NULL,                -- which @workflow function to run
    status           text        NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    input            jsonb       NOT NULL,                -- arguments the run was started with
    result           jsonb,                               -- set when status = 'completed'
    error            text,                                -- set when status = 'failed'
    attempt          integer     NOT NULL DEFAULT 0,      -- +1 on every claim; also the fencing token
    lease_owner      text,                                -- worker holding the run; NULL if unclaimed
    lease_expires_at timestamptz,                         -- owner must heartbeat before this time
    next_run_at      timestamptz NOT NULL DEFAULT now(),  -- not claimable before this (backoff, timers)
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),  -- every UPDATE sets it explicitly
    -- A lease has both parts or neither.
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL))
);

-- The claim query (S3) looks for runs that are due ...
CREATE INDEX workflow_runs_due_idx
    ON workflow_runs (next_run_at) WHERE status = 'pending';

-- ... or runs whose worker stopped heartbeating (lease expired).
CREATE INDEX workflow_runs_lease_idx
    ON workflow_runs (lease_expires_at) WHERE status = 'running';

-- One row per finished step: the checkpoint that makes replay possible.
CREATE TABLE step_results (
    run_id     uuid        NOT NULL REFERENCES workflow_runs (id) ON DELETE CASCADE,
    step_key   text        NOT NULL,   -- the key passed to ctx.step()
    output     jsonb       NOT NULL,   -- what fn returned; replayed instead of re-running fn
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, step_key)     -- a step is checkpointed at most once per run
);
