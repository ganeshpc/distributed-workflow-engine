package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#FAIL_WORKFLOW} command.
 *
 * <p>Immutable.
 *
 * @param error failure text copied onto the instance {@code error}; not blank
 */
public record FailWorkflowAttributes(String error) {

    /**
     * Validates the error.
     *
     * @throws IllegalArgumentException if the error is blank
     */
    public FailWorkflowAttributes {
        if (error == null || error.isBlank()) {
            throw new IllegalArgumentException("error is required");
        }
    }
}
