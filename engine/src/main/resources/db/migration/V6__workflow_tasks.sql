-- Phase 14: workflow tasks. History is the source of truth; the instance and
-- step rows are a projection updated in the same transaction as each append.
--
-- workflow_event gains the facts replay needs: a reference to the scheduling
-- event, a JSON payload (input, activity output, workflow result), and the
-- activity timeout from the schedule command.
--
-- workflow_instance gains per-execution mutable state: the next event id and
-- the outstanding workflow task (at most one). workflow_step gains the id of
-- the ACTIVITY_SCHEDULED event that started its current attempt.
--
-- Expand-only. Executions admitted by Phase 13 code that are still open are
-- not resumed by Phase 14 (their history has no workflow-task events).

ALTER TABLE workflow_event ADD COLUMN scheduled_event_id BIGINT;
ALTER TABLE workflow_event ADD COLUMN payload_json JSONB;
ALTER TABLE workflow_event ADD COLUMN timeout_ms BIGINT;

ALTER TABLE workflow_instance ADD COLUMN last_event_id BIGINT NOT NULL DEFAULT 0;
ALTER TABLE workflow_instance ADD COLUMN workflow_task_scheduled_event_id BIGINT;
ALTER TABLE workflow_instance ADD COLUMN workflow_task_attempt INT NOT NULL DEFAULT 0;
ALTER TABLE workflow_instance ADD COLUMN workflow_task_dispatch_at TIMESTAMPTZ;
ALTER TABLE workflow_instance ADD COLUMN workflow_task_deadline_at TIMESTAMPTZ;

UPDATE workflow_instance i
   SET last_event_id = coalesce(
       (SELECT max(e.event_id) FROM workflow_event e WHERE e.workflow_instance_id = i.id), 0);

ALTER TABLE workflow_instance ADD CONSTRAINT chk_workflow_instance_last_event_id
    CHECK (last_event_id >= 0);
ALTER TABLE workflow_instance ADD CONSTRAINT chk_workflow_instance_workflow_task_attempt
    CHECK (workflow_task_attempt >= 0);

ALTER TABLE workflow_step ADD COLUMN scheduled_event_id BIGINT;
