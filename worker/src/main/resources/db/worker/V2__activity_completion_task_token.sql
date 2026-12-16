-- The stored result must carry the task token so a redelivery publishes a
-- completion the engine will accept. Nullable: rows written before Phase 15
-- have no token, and a republish of those rows is discarded by the engine.

ALTER TABLE activity_completion ADD COLUMN task_token VARCHAR(64);
