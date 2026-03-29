CREATE TABLE IF NOT EXISTS tasks (
    id          TEXT PRIMARY KEY,
    type        TEXT NOT NULL,
    payload     BYTEA,
    queue       TEXT NOT NULL DEFAULT 'default',
    priority    INT NOT NULL DEFAULT 2,
    status      TEXT NOT NULL DEFAULT 'pending',
    max_retries INT NOT NULL DEFAULT 0,
    retry_count INT NOT NULL DEFAULT 0,
    timeout_ms  BIGINT NOT NULL DEFAULT 0,
    delay_ms    BIGINT NOT NULL DEFAULT 0,
    unique_for_ms BIGINT NOT NULL DEFAULT 0,
    last_error  TEXT NOT NULL DEFAULT '',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    scheduled_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);

CREATE INDEX idx_tasks_status_priority ON tasks (status, priority DESC, created_at ASC);
CREATE INDEX idx_tasks_queue_status ON tasks (queue, status);
CREATE INDEX idx_tasks_type ON tasks (type);
CREATE INDEX idx_tasks_scheduled ON tasks (scheduled_at) WHERE status = 'scheduled';

CREATE TABLE IF NOT EXISTS task_results (
    task_id     TEXT PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    status      TEXT NOT NULL,
    output      BYTEA,
    error       TEXT NOT NULL DEFAULT '',
    duration_ms BIGINT NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);