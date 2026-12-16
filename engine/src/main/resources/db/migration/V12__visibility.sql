-- Phase 20: visibility list. Not workflow_event, and not the GET projection.
--
-- The append transaction inserts one visibility_task for the execution's state
-- after that transaction. VisibilityIndexer deletes the task only in the same
-- transaction that upserts workflow_visibility, and only when last_event_id
-- moves forward. There is no high-water mark: a task that commits after a
-- later insert is still selected on a later pass.
--
-- The list can lag history. GET /api/v1/workflows/{id} does not read these
-- tables. Idempotency keys and input/output payloads are not stored here.
-- task_queue is copied from the instance (Phase 15). parent_workflow_id is
-- set when the run is a child. CONTINUED_AS_NEW is a terminal status.

CREATE TABLE visibility_task (
    id              UUID         PRIMARY KEY,
    workflow_id     UUID         NOT NULL,
    event_id        BIGINT       NOT NULL,
    workflow_type   VARCHAR(64)  NOT NULL,
    status          VARCHAR(32)  NOT NULL,
    start_time      TIMESTAMPTZ  NOT NULL,
    close_time      TIMESTAMPTZ,
    task_queue      VARCHAR(255),
    parent_workflow_id UUID,
    not_before      TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uq_visibility_task_workflow_event UNIQUE (workflow_id, event_id),
    CONSTRAINT chk_visibility_task_event_id CHECK (event_id >= 1),
    CONSTRAINT chk_visibility_task_status CHECK (status IN (
        'PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'COMPENSATING', 'COMPENSATED',
        'CONTINUED_AS_NEW'))
);

CREATE INDEX idx_visibility_task_due ON visibility_task (not_before, id);

CREATE TABLE workflow_visibility (
    workflow_id     UUID         PRIMARY KEY,
    workflow_type   VARCHAR(64)  NOT NULL,
    status          VARCHAR(32)  NOT NULL,
    start_time      TIMESTAMPTZ  NOT NULL,
    close_time      TIMESTAMPTZ,
    task_queue      VARCHAR(255),
    parent_workflow_id UUID,
    last_event_id   BIGINT       NOT NULL,
    CONSTRAINT chk_workflow_visibility_event_id CHECK (last_event_id >= 1),
    CONSTRAINT chk_workflow_visibility_status CHECK (status IN (
        'PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'COMPENSATING', 'COMPENSATED',
        'CONTINUED_AS_NEW'))
);

CREATE INDEX idx_workflow_visibility_start
    ON workflow_visibility (start_time DESC, workflow_id DESC);

CREATE INDEX idx_workflow_visibility_type_status
    ON workflow_visibility (workflow_type, status, start_time DESC, workflow_id DESC);
