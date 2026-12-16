package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#SCHEDULE_ACTIVITY} command.
 *
 * <p>The activity name is both the activity type the worker looks up and the
 * activity's identity within the execution. Non-determinism checks compare the
 * name with the recorded {@link HistoryEventType#ACTIVITY_SCHEDULED} event. The
 * timeout is recorded but is not part of that comparison.
 *
 * <p>Immutable.
 *
 * @param activityName activity to run, for example {@code CREATE_ORDER}; not blank
 * @param startToCloseTimeoutMillis per-attempt deadline the engine enforces from
 * its clock; null means the attempt never times out; must not be negative
 * @param heartbeatTimeoutMillis how long an attempt may go without a heartbeat;
 * null means no heartbeat deadline; must not be negative. Phase 23
 * @param retryPolicy server-side retry for this activity; null means one attempt
 * and no retry. Phase 23. Not compared for non-determinism
 */
public record ScheduleActivityAttributes(
        String activityName,
        Long startToCloseTimeoutMillis,
        Long heartbeatTimeoutMillis,
        RetryPolicy retryPolicy
) {

    /**
     * Schedule with a start-to-close timeout and no heartbeat timeout or retry.
     *
     * <p>This is the Phase 14 shape. {@code ORDER} uses it.
     *
     * @param activityName activity to run; not blank
     * @param startToCloseTimeoutMillis per-attempt deadline; null means none
     */
    public ScheduleActivityAttributes(String activityName, Long startToCloseTimeoutMillis) {
        this(activityName, startToCloseTimeoutMillis, null, null);
    }

    /**
     * Validates the name and the timeouts.
     *
     * @throws IllegalArgumentException if the name is blank or a timeout is negative
     */
    public ScheduleActivityAttributes {
        if (activityName == null || activityName.isBlank()) {
            throw new IllegalArgumentException("activityName is required");
        }
        if (startToCloseTimeoutMillis != null && startToCloseTimeoutMillis < 0) {
            throw new IllegalArgumentException("startToCloseTimeoutMillis must not be negative");
        }
        if (heartbeatTimeoutMillis != null && heartbeatTimeoutMillis < 0) {
            throw new IllegalArgumentException("heartbeatTimeoutMillis must not be negative");
        }
    }
}
