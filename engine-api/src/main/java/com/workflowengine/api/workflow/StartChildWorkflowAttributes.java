package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#START_CHILD_WORKFLOW} command.
 *
 * <p>The engine records this as {@link HistoryEventType#CHILD_WORKFLOW_STARTED}
 * on the parent and, in that same transaction, admits the child execution.
 * {@code workflowId} is optional. When the workflow function leaves it null,
 * the engine assigns an id and replay copies that id from history so the next
 * decision names the same child. A function-supplied id must be stable across
 * replays; generating one with {@code UUID.randomUUID} on the workflow thread
 * is non-deterministic.
 *
 * <p>Immutable.
 *
 * @param workflowType child workflow type, for example {@code CHILD_ECHO}; not blank
 * @param inputJson child input JSON text; not blank. The engine stores it as JSONB
 * @param workflowId child run id, or null when the engine assigns one
 */
public record StartChildWorkflowAttributes(String workflowType, String inputJson, String workflowId) {

    /**
     * Validates the type and the input.
     *
     * @throws IllegalArgumentException if the type or input is blank, or the id is blank
     */
    public StartChildWorkflowAttributes {
        if (workflowType == null || workflowType.isBlank()) {
            throw new IllegalArgumentException("workflowType is required");
        }
        if (inputJson == null || inputJson.isBlank()) {
            throw new IllegalArgumentException("inputJson is required");
        }
        if (workflowId != null && workflowId.isBlank()) {
            throw new IllegalArgumentException("workflowId is blank");
        }
    }
}
