-- Phase 23: the activity's error type travels with the stored completion so a
-- redelivery still tells the engine whether the failure is retryable.

ALTER TABLE activity_completion ADD COLUMN error_type TEXT;
