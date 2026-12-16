package com.workflowengine.sdk;

import lombok.Getter;

/**
 * A recorded child-workflow failure, thrown into the parent on replay.
 *
 * <p>Phase 19. {@link Workflow#executeChild} throws this when history holds
 * {@code CHILD_WORKFLOW_FAILED} for the child the parent just started. The
 * parent catches it to take another path. If it escapes the workflow method,
 * the SDK turns it into {@code FAIL_WORKFLOW} with {@link #getError()}. It is
 * not a workflow-task failure.
 *
 * <p>Thrown on the workflow thread. Immutable. A blank recorded error is
 * replaced with {@code CHILD_WORKFLOW_FAILED}.
 */
@Getter
public class ChildWorkflowFailure extends RuntimeException {

    /** Child lineage id the parent awaited, when replay knew it; may be null. */
    private final String childWorkflowId;

    /** Failure text from history. Never blank. */
    private final String error;

    /**
     * Creates a failure the parent can catch.
     *
     * @param childWorkflowId child lineage id; may be null
     * @param error recorded error, or null or blank to use a synthetic one
     */
    public ChildWorkflowFailure(String childWorkflowId, String error) {
        super(shown(error));
        this.childWorkflowId = childWorkflowId;
        this.error = getMessage();
    }

    /**
     * Uses the recorded error, or a synthetic one when history left it blank.
     *
     * @param error recorded error; may be null or blank
     * @return the text the parent and {@code FAIL_WORKFLOW} will see
     */
    private static String shown(String error) {
        if (error == null || error.isBlank()) {
            return "CHILD_WORKFLOW_FAILED";
        }
        return error;
    }
}
