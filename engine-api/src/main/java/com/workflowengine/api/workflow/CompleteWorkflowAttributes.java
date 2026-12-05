package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#COMPLETE_WORKFLOW} command.
 *
 * <p>Immutable.
 *
 * @param resultJson workflow result JSON text copied onto the instance
 * {@code output_json}; may be null
 */
public record CompleteWorkflowAttributes(String resultJson) {
}
