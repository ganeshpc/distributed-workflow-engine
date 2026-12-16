package com.workflowengine.history;

import com.workflowengine.api.workflow.HistoryEventType;

/**
 * An event a transaction is about to append, before it has an id.
 *
 * <p>{@link WorkflowHistory#append} assigns the next {@code event_id}, applies
 * the event to the projection through {@link WorkflowProjection}, and persists
 * it. Fields that do not apply to the type are null. Use the static factories;
 * they name every event the engine writes.
 *
 * <p>Immutable value; confined to the caller's transaction.
 *
 * @param type event kind; not null
 * @param activityName activity for {@code ACTIVITY_*} events, or the change id
 * for {@code MARKER_RECORDED}
 * @param scheduledEventId scheduling event this one answers
 * @param attempt workflow-task attempt on {@code WORKFLOW_TASK_*} events, or the
 * marker version on {@code MARKER_RECORDED}; ignored for activity events, whose
 * attempt comes from the projection row
 * @param payloadJson input, activity output, or workflow result JSON
 * @param error failure text
 * @param detail human-readable explanation, not replayed
 * @param timeoutMillis start-to-close timeout on {@code ACTIVITY_SCHEDULED}
 */
public record NewHistoryEvent(
        HistoryEventType type,
        String activityName,
        Long scheduledEventId,
        Integer attempt,
        String payloadJson,
        String error,
        String detail,
        Long timeoutMillis
) {

    /**
     * Admission. Always the first event.
     *
     * @param inputJson workflow input JSON
     * @return draft
     */
    public static NewHistoryEvent admitted(String inputJson) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_ADMITTED, null, null, null, inputJson, null, null, null);
    }

    /**
     * A workflow task with the given attempt.
     *
     * @param attempt 1 for a new task, higher for a retry
     * @return draft
     */
    public static NewHistoryEvent workflowTaskScheduled(int attempt) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, attempt, null, null, null, null);
    }

    /**
     * The commands of the referenced workflow task were accepted.
     *
     * @param scheduledEventId the task's scheduling event id
     * @param attempt the task's attempt
     * @return draft
     */
    public static NewHistoryEvent workflowTaskCompleted(long scheduledEventId, int attempt) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TASK_COMPLETED,
                null, scheduledEventId, attempt, null, null, null, null);
    }

    /**
     * The referenced workflow task failed; none of its commands are appended.
     *
     * @param scheduledEventId the task's scheduling event id
     * @param attempt the task's attempt
     * @param cause {@code NON_DETERMINISTIC}, {@code BAD_COMMAND},
     * {@code UNSUPPORTED_VERSION}, or {@code WORKER_FAILURE}
     * @param detail what disagreed, or the worker's failure text
     * @return draft
     */
    public static NewHistoryEvent workflowTaskFailed(long scheduledEventId, int attempt, String cause, String detail) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TASK_FAILED,
                null, scheduledEventId, attempt, null, cause, detail, null);
    }

    /**
     * The referenced workflow task passed its deadline.
     *
     * @param scheduledEventId the task's scheduling event id
     * @param attempt the task's attempt
     * @return draft
     */
    public static NewHistoryEvent workflowTaskTimedOut(long scheduledEventId, int attempt) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TASK_TIMED_OUT,
                null, scheduledEventId, attempt, null, null, null, null);
    }

    /**
     * An accepted schedule-activity command.
     *
     * @param activityName activity to run
     * @param timeoutMillis start-to-close timeout; null means none
     * @return draft
     */
    public static NewHistoryEvent activityScheduled(String activityName, Long timeoutMillis) {
        return new NewHistoryEvent(HistoryEventType.ACTIVITY_SCHEDULED,
                activityName, null, null, null, null, null, timeoutMillis);
    }

    /**
     * The activity returned success.
     *
     * @param activityName activity that ran
     * @param scheduledEventId its {@code ACTIVITY_SCHEDULED} id
     * @param outputJson its output JSON
     * @return draft
     */
    public static NewHistoryEvent activityCompleted(String activityName, Long scheduledEventId, String outputJson) {
        return new NewHistoryEvent(HistoryEventType.ACTIVITY_COMPLETED,
                activityName, scheduledEventId, null, outputJson, null, null, null);
    }

    /**
     * The activity returned failure.
     *
     * @param activityName activity that ran
     * @param scheduledEventId its {@code ACTIVITY_SCHEDULED} id
     * @param outputJson optional output JSON the worker sent; may be null
     * @param error failure text
     * @return draft
     */
    public static NewHistoryEvent activityFailed(
            String activityName, Long scheduledEventId, String outputJson, String error) {
        return new NewHistoryEvent(HistoryEventType.ACTIVITY_FAILED,
                activityName, scheduledEventId, null, outputJson, error, null, null);
    }

    /**
     * The activity's attempt passed its deadline.
     *
     * @param activityName activity that timed out
     * @param scheduledEventId its {@code ACTIVITY_SCHEDULED} id
     * @param error the timeout error text
     * @return draft
     */
    public static NewHistoryEvent activityTimedOut(String activityName, Long scheduledEventId, String error) {
        return new NewHistoryEvent(HistoryEventType.ACTIVITY_TIMED_OUT,
                activityName, scheduledEventId, null, null, error, null, null);
    }

    /**
     * An accepted complete-workflow command.
     *
     * @param resultJson result JSON; may be null
     * @return draft
     */
    public static NewHistoryEvent workflowCompleted(String resultJson) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_COMPLETED, null, null, null, resultJson, null, null, null);
    }

    /**
     * An accepted fail-workflow command.
     *
     * @param error failure text
     * @return draft
     */
    public static NewHistoryEvent workflowFailed(String error) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_FAILED, null, null, null, null, error, null, null);
    }

    /**
     * An accepted version-marker command.
     *
     * <p>The change id is stored as the activity name and the version as the
     * attempt, which {@link WorkflowHistory#toApi} copies back onto the replay
     * event. The projection ignores this event.
     *
     * @param changeId change id from the command; 1..64 characters
     * @param version version the command recorded
     * @return draft
     */
    public static NewHistoryEvent markerRecorded(String changeId, int version) {
        return new NewHistoryEvent(HistoryEventType.MARKER_RECORDED, changeId, null, version, null, null, null, null);
    }
}
