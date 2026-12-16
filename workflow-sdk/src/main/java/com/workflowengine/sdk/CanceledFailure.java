package com.workflowengine.sdk;

/**
 * The workflow observed {@code WORKFLOW_CANCEL_REQUESTED} at a yield point.
 *
 * <p>Phase 23. An activity stub, {@link Workflow#sleep}, or {@link Workflow#await}
 * throws this when the cancel event is visible before the next command and the
 * call is not inside {@link Workflow#runDetached}. Workflow code catches it to
 * run cleanup, such as compensation, and then rethrows it. The SDK records
 * {@code CANCEL_WORKFLOW}. This is not a workflow-task failure and not an
 * {@link ActivityFailure}. An uncaught value closes the execution as
 * {@code CANCELED}.
 *
 * <p>Thrown on the workflow thread. Immutable. Cleanup that must schedule
 * activities runs inside {@link Workflow#runDetached}, which does not throw
 * this exception.
 */
public class CanceledFailure extends RuntimeException {

    /**
     * Creates the cancellation signal workflow code catches.
     */
    public CanceledFailure() {
        super("CANCELED");
    }
}
