package com.workflowengine.sdk;

import lombok.Getter;

/**
 * Deliberate failure of the workflow execution, thrown by workflow code.
 *
 * <p>Compensation and other business paths throw this when the execution
 * should close as failed. The SDK records {@code FAIL_WORKFLOW} with
 * {@link #getError()}. This is not a workflow-task failure: the engine
 * appends {@code WORKFLOW_FAILED} and does not retry the decision. An
 * unexpected exception that is not this type and not {@link ActivityFailure}
 * fails the task instead and leaves the execution open.
 *
 * <p>Thrown on the workflow thread. Immutable. A blank error is rejected by
 * the command once the SDK records it, and that rejection becomes a
 * workflow-task failure rather than a closed execution.
 */
@Getter
public class WorkflowFailure extends RuntimeException {

    /** Failure text copied onto {@code FAIL_WORKFLOW}. Not blank when the command is built. */
    private final String error;

    /**
     * Creates a workflow failure.
     *
     * @param error text the execution closes with; not null
     */
    public WorkflowFailure(String error) {
        super(error);
        this.error = error;
    }
}
