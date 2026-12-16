-- Phase 19: child workflows and continue-as-new.
--
-- A run stays one workflow_instance row. Continue-as-new inserts a new run
-- linked by lineage_id and continued_from_workflow_id; the closed run stores
-- continued_workflow_id. A child is a new run whose parent_workflow_id names
-- the run that started it. Both the parent event and the new run are written
-- in one local transaction (not XA): a crash commits neither or both.
--
-- workflow_event records the link replay needs: parent_workflow_id on the
-- child's WORKFLOW_ADMITTED, related_workflow_id for the other run, and
-- workflow_type on CHILD_WORKFLOW_STARTED.

ALTER TABLE workflow_instance DROP CONSTRAINT chk_workflow_instance_status;
ALTER TABLE workflow_instance ADD CONSTRAINT chk_workflow_instance_status
    CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED', 'COMPENSATING', 'COMPENSATED', 'CONTINUED_AS_NEW'));

ALTER TABLE workflow_instance ADD COLUMN parent_workflow_id UUID;
ALTER TABLE workflow_instance ADD COLUMN lineage_id UUID;
ALTER TABLE workflow_instance ADD COLUMN continued_from_workflow_id UUID;
ALTER TABLE workflow_instance ADD COLUMN continued_workflow_id UUID;

UPDATE workflow_instance SET lineage_id = id WHERE lineage_id IS NULL;
ALTER TABLE workflow_instance ALTER COLUMN lineage_id SET NOT NULL;

CREATE INDEX idx_workflow_instance_parent ON workflow_instance (parent_workflow_id);
CREATE INDEX idx_workflow_instance_lineage ON workflow_instance (lineage_id);

ALTER TABLE workflow_event ADD COLUMN parent_workflow_id UUID;
ALTER TABLE workflow_event ADD COLUMN related_workflow_id UUID;
ALTER TABLE workflow_event ADD COLUMN workflow_type VARCHAR(64);
