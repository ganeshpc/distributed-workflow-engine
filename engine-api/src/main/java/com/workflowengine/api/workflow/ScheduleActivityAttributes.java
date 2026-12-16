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
 */
public record ScheduleActivityAttributes(String activityName, Long startToCloseTimeoutMillis) {

    /**
     * Validates the name and the timeout.
     *
     * @throws IllegalArgumentException if the name is blank or the timeout is negative
     */
    public ScheduleActivityAttributes {
        if (activityName == null || activityName.isBlank()) {
            throw new IllegalArgumentException("activityName is required");
        }
        if (startToCloseTimeoutMillis != null && startToCloseTimeoutMillis < 0) {
            throw new IllegalArgumentException("startToCloseTimeoutMillis must not be negative");
        }
    }
}
