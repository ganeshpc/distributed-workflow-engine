package com.workflowengine.sdk;

/**
 * Replay produced commands that are not the recorded command events.
 *
 * <p>{@link WorkflowReplayer} throws this when a workflow class, run against a
 * recorded history, does not reproduce that history's commands exactly. The
 * message starts with {@code NON_DETERMINISTIC}. The live worker does not
 * throw this: it returns the commands, and the engine's {@code CommandMatcher}
 * records {@code NON_DETERMINISTIC} on the workflow task. The execution stays
 * open either way.
 *
 * <p>Immutable. Thrown on the caller thread, not the workflow thread.
 */
public class NonDeterministicWorkflowException extends RuntimeException {

    /**
     * Creates the failure.
     *
     * @param detail what disagreed; not null
     */
    public NonDeterministicWorkflowException(String detail) {
        super("NON_DETERMINISTIC: " + detail);
    }
}
