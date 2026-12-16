-- Phase 17 durable timers. Expand-only. workflow_event gains the timer id or
-- signal name and the engine-clock fire time. workflow_timer is the poller's
-- store: a row exists from TIMER_STARTED until TIMER_FIRED deletes it in the
-- same transaction, so a restart cannot fire a timer twice and cannot lose one.

ALTER TABLE workflow_event ADD COLUMN event_name VARCHAR(128);
ALTER TABLE workflow_event ADD COLUMN fire_at TIMESTAMPTZ;

CREATE TABLE workflow_timer (
    workflow_instance_id UUID        NOT NULL REFERENCES workflow_instance (id),
    started_event_id     BIGINT      NOT NULL,
    timer_id             VARCHAR(128) NOT NULL,
    fire_at              TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (workflow_instance_id, started_event_id)
);

CREATE INDEX idx_workflow_timer_fire_at ON workflow_timer (fire_at);
