package com.workflowengine.sdk;

import java.time.Duration;

/**
 * Options for every call through one activity stub.
 *
 * <p>Phase 16 carries the start-to-close timeout only. That value is copied
 * onto each {@code SCHEDULE_ACTIVITY} command; the engine turns it into the
 * activity's {@code deadline_at}. The timeout is not part of the
 * non-determinism comparison, but a workflow must still pass the same value
 * on every replay so a recorded history stays explainable. Phase 23 adds
 * retry and heartbeat settings beside this timeout; callers should build
 * options in one place so those fields have somewhere to land.
 *
 * <p>Immutable. Safe to share across workflow threads. A null or negative
 * timeout is rejected at construction and does not reach the engine.
 *
 * @param startToCloseTimeout per-attempt deadline; not null, not negative
 */
public record ActivityOptions(Duration startToCloseTimeout) {

    /**
     * Rejects a missing or negative timeout.
     *
     * @throws IllegalArgumentException if {@code startToCloseTimeout} is null or negative
     */
    public ActivityOptions {
        if (startToCloseTimeout == null || startToCloseTimeout.isNegative()) {
            throw new IllegalArgumentException("startToCloseTimeout is required and must not be negative");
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
