package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#CANCEL_WORKFLOW} command.
 *
 * <p>Phase 23. The command has no payload: the workflow has already observed
 * {@link HistoryEventType#WORKFLOW_CANCEL_REQUESTED} and finished the cleanup
 * it wanted to run. The engine records {@link HistoryEventType#WORKFLOW_CANCELED}
 * and the projection status becomes {@code CANCELED}.
 *
 * <p>Immutable. The empty record exists so {@link WorkflowCommand} stays a
 * tagged union with one attributes object per command type.
 */
public record CancelWorkflowAttributes() {
}
