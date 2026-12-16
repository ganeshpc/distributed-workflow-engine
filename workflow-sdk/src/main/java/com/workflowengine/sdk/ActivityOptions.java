package com.workflowengine.sdk;

import com.workflowengine.api.workflow.RetryPolicy;

import java.time.Duration;

/**
 * Options for every call through one activity stub.
 *
 * <p>The start-to-close timeout is copied onto each {@code SCHEDULE_ACTIVITY}
 * command; the engine turns it into the activity's {@code deadline_at}. Phase
 * 23 adds an optional heartbeat timeout and a {@link RetryPolicy}. A null
 * heartbeat timeout means the attempt has no heartbeat deadline. A null retry
 * policy means one attempt, which is what {@code ORDER} sends. None of these
 * values are part of the non-determinism comparison, but a workflow must still
 * pass the same values on every replay so a recorded history stays explainable.
 *
 * <p>Immutable. Safe to share across workflow threads. A null or negative
 * start-to-close timeout is rejected at construction and does not reach the engine.
 *
 * @param startToCloseTimeout per-attempt deadline; not null, not negative
 * @param heartbeatTimeout how long one attempt may go without a heartbeat; null means none
 * @param retryPolicy server-side retry; null means one attempt
 */
public record ActivityOptions(Duration startToCloseTimeout, Duration heartbeatTimeout, RetryPolicy retryPolicy) {

    /**
     * Options with only a start-to-close timeout.
     *
     * @param startToCloseTimeout per-attempt deadline; not null, not negative
     */
    public ActivityOptions(Duration startToCloseTimeout) {
        this(startToCloseTimeout, null, null);
    }

    /**
     * Rejects a missing or negative start-to-close timeout, or a negative heartbeat timeout.
     *
     * @throws IllegalArgumentException if a timeout is missing or negative
     */
    public ActivityOptions {
        if (startToCloseTimeout == null || startToCloseTimeout.isNegative()) {
            throw new IllegalArgumentException("startToCloseTimeout is required and must not be negative");
        }
        if (heartbeatTimeout != null && heartbeatTimeout.isNegative()) {
            throw new IllegalArgumentException("heartbeatTimeout must not be negative");
        }
    }

    /**
     * Options with only a start-to-close timeout.
     *
     * @param startToCloseTimeout per-attempt deadline; not null, not negative
     * @return the options
     */
    public static ActivityOptions startToClose(Duration startToCloseTimeout) {
        return new ActivityOptions(startToCloseTimeout);
    }
}
