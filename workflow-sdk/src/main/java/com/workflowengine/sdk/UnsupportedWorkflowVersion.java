package com.workflowengine.sdk;

import lombok.Getter;

/**
 * The recorded version of a change is outside the range this code supports.
 *
 * <p>Thrown from {@link Workflow#getVersion} on the workflow thread. It extends
 * {@link Error} so a workflow {@code catch (Exception)} does not swallow it
 * and continue on a branch this binary cannot replay. The SDK fails the
 * workflow task and clears the command list. The execution stays open. The
 * engine records cause {@code UNSUPPORTED_VERSION} and schedules a retry, so
 * a later worker whose range includes the recorded version can decide the task.
 * The same code fails the same way. This is not {@link WorkflowFailure}: the
 * execution is not closed.
 *
 * <p>The message is the documented reason and starts with {@link #REASON}.
 * Deterministic: the values are the change id, the recorded or default
 * version, and the bounds the code passed. No clock is read.
 */
@Getter
public class UnsupportedWorkflowVersion extends Error {

    /**
     * Workflow-task failure cause. The engine copies this onto
     * {@code WORKFLOW_TASK_FAILED} when the worker's failure text starts with it.
     */
    public static final String REASON = "UNSUPPORTED_VERSION";

    /** Change id the call named. */
    private final String changeId;

    /** Version history recorded, or {@link Workflow#DEFAULT_VERSION} when it recorded none. */
    private final int version;

    /** Lowest version this call accepts. */
    private final int minSupported;

    /** Highest version this call accepts. */
    private final int maxSupported;

    /**
     * Creates the failure with the documented reason text.
     *
     * @param changeId change the call named; not null
     * @param version recorded version, or the default when history has no marker
     * @param minSupported inclusive lower bound the code passed
     * @param maxSupported inclusive upper bound the code passed
     */
    public UnsupportedWorkflowVersion(String changeId, int version, int minSupported, int maxSupported) {
        super(REASON + ": changeId=" + changeId + " version=" + version
                + " supported=[" + minSupported + "," + maxSupported + "]");
        this.changeId = changeId;
        this.version = version;
        this.minSupported = minSupported;
        this.maxSupported = maxSupported;
    }

    /**
     * Throws when {@code version} is outside the inclusive range.
     *
     * @param changeId change the call named
     * @param version candidate version
     * @param minSupported inclusive lower bound
     * @param maxSupported inclusive upper bound
     * @throws UnsupportedWorkflowVersion if {@code version} is out of range
     */
    static void check(String changeId, int version, int minSupported, int maxSupported) {
        if (version < minSupported || version > maxSupported) {
            throw new UnsupportedWorkflowVersion(changeId, version, minSupported, maxSupported);
        }
    }
}
