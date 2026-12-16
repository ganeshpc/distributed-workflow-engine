package com.workflowengine.sdk;

import lombok.Getter;

/**
 * A recorded activity failure or timeout, thrown into workflow code on replay.
 *
 * <p>The stub throws this when history holds {@code ACTIVITY_FAILED} or
 * {@code ACTIVITY_TIMED_OUT} for the call the workflow just made. Workflow
 * code catches it to compensate or to choose another path. If it escapes the
 * workflow method, the SDK turns it into {@code FAIL_WORKFLOW} with
 * {@link #getError()}. It is not a workflow-task failure: the execution
 * closes only because the workflow failed it.
 *
 * <p>Thrown on the workflow thread during replay. The instance is immutable.
 * A blank recorded error is replaced with {@code ACTIVITY_FAILED:} plus the
 * activity name so the failure text is never empty.
 */
@Getter
public class ActivityFailure extends RuntimeException {

    /** Activity the failed call scheduled, for example {@code PROCESS_PAYMENT}. */
    private final String activityName;

    /** Failure text from history. Never blank. */
    private final String error;

    /**
     * Creates a failure the workflow can catch.
     *
     * @param activityName activity that failed; not blank
     * @param error recorded error, or null or blank to use a synthetic one
     */
    public ActivityFailure(String activityName, String error) {
        super(shown(activityName, error));
        this.activityName = activityName;
        this.error = getMessage();
    }

    /**
     * Uses the recorded error, or a synthetic one when history left it blank.
     *
     * @param activityName activity name; not blank
     * @param error recorded error; may be null or blank
     * @return the text workflow code and {@code FAIL_WORKFLOW} will see
     */
    private static String shown(String activityName, String error) {
        if (error == null || error.isBlank()) {
            return "ACTIVITY_FAILED:" + activityName;
        }
        return error;
    }
}
