-- Lab 4, step 1: task queue. Idempotent, applied after 001_schema.sql (initdb in Compose, Job db-migrate in k8s).
CREATE TABLE IF NOT EXISTS tasks (
    id           BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- CASCADE keeps DELETE /surgery-queue/{id} working for records that already have tasks.
    record_id    BIGINT       NOT NULL REFERENCES surgery_queue (id) ON DELETE CASCADE,
    status       VARCHAR(20)  NOT NULL DEFAULT 'queued',
    seed         BIGINT       NOT NULL,
    attempts     INTEGER      NOT NULL DEFAULT 0,
    max_attempts INTEGER      NOT NULL DEFAULT 3,
    token        BIGINT       NOT NULL DEFAULT 0,
    lease_until  TIMESTAMPTZ,
    worker_id    VARCHAR(253),
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    started_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ,
    CONSTRAINT tasks_status_chk CHECK (status IN ('queued', 'running', 'done', 'failed'))
);

-- Serves the claim subquery (status = 'queued' ORDER BY created_at) and the status counts for the gauges.
CREATE INDEX IF NOT EXISTS ix_tasks_status_created_at ON tasks (status, created_at);

CREATE TABLE IF NOT EXISTS task_results (
    task_id    BIGINT       PRIMARY KEY REFERENCES tasks (id) ON DELETE CASCADE,
    token      BIGINT       NOT NULL,
    worker_id  VARCHAR(253) NOT NULL,
    result     JSONB        NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL DEFAULT now()
);
