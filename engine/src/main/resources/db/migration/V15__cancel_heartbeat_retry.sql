-- Phase 23: cancellation flag, heartbeat deadline, and durable activity retries.
-- Heartbeats and intermediate retries are matching state. They are not history events.
-- CANCELED and TERMINATED are terminal instance statuses. Spelling is one L.

ALTER TABLE workflow_instance DROP CONSTRAINT chk_workflow_instance_status;
ALTER TABLE workflow_instance ADD CONSTRAINT chk_workflow_instance_status
    CHECK (status IN (
        'PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'COMPENSATING', 'COMPENSATED',
        'CANCELED', 'TERMINATED'
    ));

ALTER TABLE workflow_instance ADD COLUMN cancel_requested BOOLEAN NOT NULL DEFAULT FALSE;

ALTER TABLE workflow_step ADD COLUMN heartbeat_deadline_at TIMESTAMPTZ;

CREATE TABLE activity_retry (
    workflow_instance_id   UUID             NOT NULL
        REFERENCES workflow_instance (id),
    scheduled_event_id     BIGINT           NOT NULL,
    activity_name          VARCHAR(64)      NOT NULL,
    attempt                INT              NOT NULL,
    phase                  VARCHAR(16)      NOT NULL,
    next_attempt_at        TIMESTAMPTZ,
    heartbeat_timeout_ms   BIGINT,
    last_heartbeat_at      TIMESTAMPTZ,
    heartbeat_details      TEXT,
    initial_interval_ms    BIGINT           NOT NULL,
    backoff_coefficient    DOUBLE PRECISION NOT NULL,
    maximum_interval_ms    BIGINT           NOT NULL,
    maximum_attempts       INT              NOT NULL,
    non_retryable_types    TEXT             NOT NULL,
    last_error             TEXT,
    last_error_type        TEXT,
    start_to_close_ms      BIGINT,
    started_at             TIMESTAMPTZ      NOT NULL,
    PRIMARY KEY (workflow_instance_id, scheduled_event_id),
    CONSTRAINT chk_activity_retry_phase CHECK (phase IN ('IN_FLIGHT', 'WAITING')),
    CONSTRAINT chk_activity_retry_attempt CHECK (attempt >= 1),
    CONSTRAINT chk_activity_retry_maximum_attempts CHECK (maximum_attempts >= 0)
);

CREATE INDEX idx_activity_retry_waiting
    ON activity_retry (workflow_instance_id, next_attempt_at)
    WHERE phase = 'WAITING';
