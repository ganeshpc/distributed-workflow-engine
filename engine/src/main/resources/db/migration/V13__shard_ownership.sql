-- Phase 21: shard ownership. One history server holds each shard.
--
-- shard_id is stored at admission and never changes. An HTTP start stores
-- Math.floorMod(workflowId.hashCode(), shard count). A child or a
-- continue-as-new run copies its parent's shard_id and may disagree with the
-- hash of its own id, so one lease fences the parent event and the new run.
-- Changing the shard count for a database that already has executions is not
-- supported.
--
-- shard_lease.epoch is the fencing token. It increases when a server acquires,
-- steals, or releases the shard. An append transaction locks that row and
-- appends only when owner_id and epoch are still the values that server
-- acquired. leased_until is an engine Clock instant, not PostgreSQL now().
--
-- Expand-only. Rows that already existed get shard_id 0, which may not match
-- the hash, and this process will not append to them. Drop the local volume
-- when upgrading a laptop database (docker compose down -v).
--
-- visibility_task (V12) stores the same shard_id so each server indexes only
-- shards it holds. Existing queue rows get 0, same as an upgraded instance.

ALTER TABLE workflow_instance ADD COLUMN shard_id INT;
UPDATE workflow_instance SET shard_id = 0 WHERE shard_id IS NULL;
ALTER TABLE workflow_instance ALTER COLUMN shard_id SET NOT NULL;
ALTER TABLE workflow_instance ADD CONSTRAINT chk_workflow_instance_shard_id
    CHECK (shard_id >= 0);
CREATE INDEX idx_workflow_instance_shard_status
    ON workflow_instance (shard_id, status);

ALTER TABLE workflow_event ADD COLUMN owner_id VARCHAR(128);

CREATE TABLE shard_lease (
    shard_id      INT PRIMARY KEY,
    owner_id      VARCHAR(128),
    epoch         BIGINT NOT NULL,
    leased_until  TIMESTAMPTZ,
    CONSTRAINT chk_shard_lease_shard_id CHECK (shard_id >= 0),
    CONSTRAINT chk_shard_lease_epoch CHECK (epoch >= 1)
);

ALTER TABLE visibility_task ADD COLUMN shard_id INT;
UPDATE visibility_task SET shard_id = 0 WHERE shard_id IS NULL;
ALTER TABLE visibility_task ALTER COLUMN shard_id SET NOT NULL;
ALTER TABLE visibility_task ADD CONSTRAINT chk_visibility_task_shard_id
    CHECK (shard_id >= 0);
CREATE INDEX idx_visibility_task_shard_due
    ON visibility_task (shard_id, not_before, id);
