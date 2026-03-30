-- Orchestrator Platform — PostgreSQL Schema

-- Version: 1.0.0
-- Requires: PostgreSQL 14+
--
-- Indexing strategy:
--   - All PKs use UUID (gen_random_uuid()) — avoids sequential hotspots,
--     safe for distributed ID generation.
--   - Foreign keys are indexed to avoid sequential scans on JOINs.
--   - Scheduler-critical queries (finding PENDING runs with due schedules)
--     are supported by partial indexes to keep index size minimal.
--   - pipeline_runs.status + created_at covered index supports the API's
--     "list active runs" query efficiently.



-- Enable UUID generation without an extension
-- (gen_random_uuid() is built-in since PG 13)


-- PIPELINES
-- Stores the canonical, versioned pipeline definition.
-- A new row is inserted on every re-registration (version bump).
-- The active definition is the row with the highest version per name.

CREATE TABLE IF NOT EXISTS pipelines (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    name            TEXT        NOT NULL,
    description     TEXT        NOT NULL DEFAULT '',
    schedule        TEXT,                           -- NULL = manual-only
    definition      JSONB       NOT NULL,           -- Full PipelineDefinition JSON
    status          TEXT        NOT NULL DEFAULT 'active'
                                CHECK (status IN ('active','paused','archived')),
    version         INTEGER     NOT NULL DEFAULT 1,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT pipelines_name_version_unique UNIQUE (name, version)
);

-- Used by API "list pipelines" (sorted by name)
CREATE INDEX IF NOT EXISTS idx_pipelines_name        ON pipelines (name);
-- Scheduler looks up active pipelines with non-null schedules
CREATE INDEX IF NOT EXISTS idx_pipelines_status_sched
    ON pipelines (status, schedule)
    WHERE status = 'active' AND schedule IS NOT NULL;
-- Latest version lookup
CREATE INDEX IF NOT EXISTS idx_pipelines_name_version ON pipelines (name, version DESC);


-- PIPELINE_RUNS
-- One row per logical execution of a pipeline.
-- logical_date is the "data interval date" — the business date the run covers.

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id              UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_id     UUID        NOT NULL REFERENCES pipelines (id) ON DELETE RESTRICT,
    pipeline_name   TEXT        NOT NULL,
    status          TEXT        NOT NULL DEFAULT 'pending'
                                CHECK (status IN ('pending','running','success','failed','cancelled','skipped')),
    trigger_type    TEXT        NOT NULL DEFAULT 'manual'
                                CHECK (trigger_type IN ('scheduled','manual','backfill')),
    logical_date    TIMESTAMPTZ NOT NULL,
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    run_config      JSONB       NOT NULL DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Prevent duplicate scheduled/backfill runs for the same logical date
    CONSTRAINT pipeline_runs_dedup UNIQUE (pipeline_name, logical_date, trigger_type)
        DEFERRABLE INITIALLY DEFERRED
);

-- Scheduler "find pending runs" query
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_status_created
    ON pipeline_runs (status, created_at)
    WHERE status IN ('pending', 'running');

-- API "list runs for pipeline" query
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_pipeline_name
    ON pipeline_runs (pipeline_name, created_at DESC);

-- Worker updates by run ID (PK covers this, but explicit for clarity)
-- Foreign key index
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_pipeline_id
    ON pipeline_runs (pipeline_id);


-- TASK_RUNS
-- One row per task per pipeline_run. Retry attempts create new rows
-- (attempt column increments). Status transitions are append-style:
-- a new row is preferred over mutating status to maintain audit history.
-- For simplicity, this schema uses an upsert pattern where the latest
-- attempt for a given (run_id, task_name) is what matters.

CREATE TABLE IF NOT EXISTS task_runs (
    id                  UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_run_id     UUID        NOT NULL REFERENCES pipeline_runs (id) ON DELETE CASCADE,
    task_name           TEXT        NOT NULL,
    status              TEXT        NOT NULL DEFAULT 'pending'
                                    CHECK (status IN ('pending','queued','running','success',
                                                      'failed','retrying','skipped','upstream_failed')),
    attempt             INTEGER     NOT NULL DEFAULT 1,
    started_at          TIMESTAMPTZ,
    finished_at         TIMESTAMPTZ,
    log_url             TEXT,                   -- S3/GCS URI for captured logs
    kubernetes_job_name TEXT,                   -- e.g. "orch-run-abc123-extract-1"
    error_message       TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT task_runs_run_task_attempt_unique
        UNIQUE (pipeline_run_id, task_name, attempt)
);

-- Scheduler "find queued/running tasks for a run" query
CREATE INDEX IF NOT EXISTS idx_task_runs_run_status
    ON task_runs (pipeline_run_id, status);

-- Worker "find my job" by k8s job name
CREATE INDEX IF NOT EXISTS idx_task_runs_k8s_job
    ON task_runs (kubernetes_job_name)
    WHERE kubernetes_job_name IS NOT NULL;

-- Observability: task duration analytics
CREATE INDEX IF NOT EXISTS idx_task_runs_task_name_created
    ON task_runs (task_name, created_at DESC);


-- PIPELINE_RUN_DEPENDENCIES (materialised DAG edges per run)
-- Populated when a pipeline run is created. Enables O(1) dependency
-- lookups without re-parsing the JSONB definition on every scheduler tick.

CREATE TABLE IF NOT EXISTS pipeline_run_dependencies (
    id                  UUID    PRIMARY KEY DEFAULT gen_random_uuid(),
    pipeline_run_id     UUID    NOT NULL REFERENCES pipeline_runs (id) ON DELETE CASCADE,
    task_name           TEXT    NOT NULL,
    depends_on_task     TEXT    NOT NULL,   -- upstream task name

    CONSTRAINT pipeline_run_deps_unique
        UNIQUE (pipeline_run_id, task_name, depends_on_task)
);

CREATE INDEX IF NOT EXISTS idx_run_deps_run_id
    ON pipeline_run_dependencies (pipeline_run_id, task_name);


-- SCHEDULER_LOCKS (distributed leader election via advisory-lock pattern)
-- A single row is upserted by the scheduler that wins the leader election.
-- Other instances detect they are not the leader and skip scheduling.

CREATE TABLE IF NOT EXISTS scheduler_locks (
    lock_key        TEXT        PRIMARY KEY,
    holder_id       TEXT        NOT NULL,   -- hostname / pod name
    acquired_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL
);


-- Helper function: automatically update updated_at timestamp

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER pipelines_updated_at
    BEFORE UPDATE ON pipelines
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();


-- Views (used by the API to simplify queries)

-- Latest version of each pipeline (the one the scheduler uses)
CREATE OR REPLACE VIEW active_pipeline_definitions AS
SELECT DISTINCT ON (name)
    id, name, description, schedule, definition, status, version, created_at, updated_at
FROM pipelines
WHERE status = 'active'
ORDER BY name, version DESC;

-- Run summary with task counts
CREATE OR REPLACE VIEW run_summary AS
SELECT
    pr.id,
    pr.pipeline_name,
    pr.status,
    pr.trigger_type,
    pr.logical_date,
    pr.started_at,
    pr.finished_at,
    pr.created_at,
    COUNT(tr.id)                                                AS total_tasks,
    COUNT(tr.id) FILTER (WHERE tr.status = 'success')          AS succeeded_tasks,
    COUNT(tr.id) FILTER (WHERE tr.status = 'failed')           AS failed_tasks,
    COUNT(tr.id) FILTER (WHERE tr.status IN ('running','queued')) AS running_tasks,
    EXTRACT(EPOCH FROM (pr.finished_at - pr.started_at))       AS duration_seconds
FROM pipeline_runs pr
LEFT JOIN task_runs tr ON tr.pipeline_run_id = pr.id
    AND tr.attempt = (
        SELECT MAX(attempt) FROM task_runs
        WHERE pipeline_run_id = pr.id AND task_name = tr.task_name
    )
GROUP BY pr.id;