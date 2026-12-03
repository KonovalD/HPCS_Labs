-- Lab 4, step 10 (variant 11, Д6): task cancellation. Idempotent, applied after 002_tasks.sql.
-- cancel_requested_at doubles as the flag a running task's worker checks between passes, and as the latency start.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS cancel_requested_at TIMESTAMPTZ;

ALTER TABLE tasks DROP CONSTRAINT IF EXISTS tasks_status_chk;
ALTER TABLE tasks ADD CONSTRAINT tasks_status_chk
    CHECK (status IN ('queued', 'running', 'done', 'failed', 'cancelled'));
