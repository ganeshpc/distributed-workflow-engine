-- Phase 15 matching state. Kafka only carries tasks and completions.
-- History is unchanged: no new event type, so @Version counts stay as in Phase 14.
-- Expand-only. Open executions get a token for the outstanding workflow task
-- and for each RUNNING activity so a restarted engine can republish them.

ALTER TABLE workflow_instance ADD COLUMN task_queue VARCHAR(128);
UPDATE workflow_instance SET task_queue = 'order-workflows' WHERE task_queue IS NULL;
ALTER TABLE workflow_instance ALTER COLUMN task_queue SET NOT NULL;

-- One row per outstanding attempt. The token is a random id, not derived from
-- the workflow id. Deleting the row makes that token unknown.
CREATE TABLE task_attempt (
    token                         VARCHAR(64)  PRIMARY KEY,
    kind                          VARCHAR(16)  NOT NULL,
    queue_name                    VARCHAR(128) NOT NULL,
    normal_queue                  VARCHAR(128) NOT NULL,
    workflow_instance_id          UUID         NOT NULL REFERENCES workflow_instance (id),
    scheduled_event_id            BIGINT       NOT NULL,
    attempt                       INT          NOT NULL,
    activity_name                 VARCHAR(64),
    routing                       VARCHAR(16)  NOT NULL,
    schedule_to_start_deadline_at TIMESTAMPTZ,
    created_at                    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT chk_task_attempt_kind CHECK (kind IN ('WORKFLOW', 'ACTIVITY')),
    CONSTRAINT chk_task_attempt_routing CHECK (routing IN ('PENDING', 'STICKY', 'NORMAL')),
    CONSTRAINT chk_task_attempt_attempt CHECK (attempt >= 1),
    CONSTRAINT uq_task_attempt_identity UNIQUE (workflow_instance_id, kind, scheduled_event_id, attempt)
);

CREATE INDEX idx_task_attempt_workflow_kind ON task_attempt (workflow_instance_id, kind);

-- Which worker's sticky queue should receive the next workflow task, and the
-- last history event that worker has cached. Not a history event.
CREATE TABLE workflow_sticky (
    workflow_instance_id UUID         PRIMARY KEY REFERENCES workflow_instance (id),
    sticky_queue         VARCHAR(128) NOT NULL,
    seen_event_id        BIGINT       NOT NULL,
    schedule_to_start_ms BIGINT       NOT NULL,
    CONSTRAINT chk_workflow_sticky_timeout CHECK (schedule_to_start_ms >= 0)
);

INSERT INTO task_attempt (
    token, kind, queue_name, normal_queue, workflow_instance_id, scheduled_event_id, attempt, routing)
SELECT gen_random_uuid()::text, 'WORKFLOW', i.task_queue, i.task_queue, i.id,
       i.workflow_task_scheduled_event_id, greatest(i.workflow_task_attempt, 1), 'PENDING'
  FROM workflow_instance i
 WHERE i.status IN ('PENDING', 'RUNNING', 'COMPENSATING')
   AND i.workflow_task_scheduled_event_id IS NOT NULL;

INSERT INTO task_attempt (
    token, kind, queue_name, normal_queue, workflow_instance_id, scheduled_event_id, attempt,
    activity_name, routing)
SELECT gen_random_uuid()::text, 'ACTIVITY', 'order-activities', 'order-activities',
       s.workflow_instance_id, s.scheduled_event_id, greatest(s.attempt, 1), s.name, 'NORMAL'
  FROM workflow_step s
  JOIN workflow_instance i ON i.id = s.workflow_instance_id
 WHERE s.status = 'RUNNING'
   AND s.scheduled_event_id IS NOT NULL
   AND i.status IN ('PENDING', 'RUNNING', 'COMPENSATING');
