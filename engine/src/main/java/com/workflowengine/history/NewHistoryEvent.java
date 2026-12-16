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
 * @param activityName activity for {@code ACTIVITY_*} events
 * @param scheduledEventId scheduling event this one answers
 * @param attempt workflow-task attempt on {@code WORKFLOW_TASK_*} events; ignored
 * for activity events, whose attempt comes from the projection row
 * @param payloadJson input, activity output, or workflow result JSON
 * @param error failure text
 * @param detail human-readable explanation, not replayed
 * @param timeoutMillis start-to-close timeout on {@code ACTIVITY_SCHEDULED}, or the
 * timer duration on {@code TIMER_STARTED}
 * @param eventName timer id or signal name; null when the event has neither
 * @param fireAt engine-clock fire time of {@code TIMER_STARTED}; null otherwise
 */
public record NewHistoryEvent(
        HistoryEventType type,
        String activityName,
        Long scheduledEventId,
        Integer attempt,
        String payloadJson,
        String error,
        String detail,
        Long timeoutMillis,
        String eventName,
        java.time.Instant fireAt
) {

    /**
     * Admission. Always the first event.
     *
     * @param inputJson workflow input JSON
     * @return draft
     */
    public static NewHistoryEvent admitted(String inputJson) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_ADMITTED, null, null, null, inputJson, null, null, null, null, null);
    }

    /**
     * A workflow task with the given attempt.
     *
     * @param attempt 1 for a new task, higher for a retry
     * @return draft
     */
    public static NewHistoryEvent workflowTaskScheduled(int attempt) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TASK_SCHEDULED, null, null, attempt, null, null, null, null, null, null);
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
                null, scheduledEventId, attempt, null, null, null, null, null, null);
    }

    /**
     * The referenced workflow task failed; none of its commands are appended.
     *
     * @param scheduledEventId the task's scheduling event id
     * @param attempt the task's attempt
     * @param cause {@code NON_DETERMINISTIC}, {@code BAD_COMMAND}, or {@code WORKER_FAILURE}
     * @param detail what disagreed, or the worker's failure text
     * @return draft
     */
    public static NewHistoryEvent workflowTaskFailed(long scheduledEventId, int attempt, String cause, String detail) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TASK_FAILED,
                null, scheduledEventId, attempt, null, cause, detail, null, null, null);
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
                null, scheduledEventId, attempt, null, null, null, null, null, null);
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
                activityName, null, null, null, null, null, timeoutMillis, null, null);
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
                activityName, scheduledEventId, null, outputJson, null, null, null, null, null);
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
                activityName, scheduledEventId, null, outputJson, error, null, null, null, null);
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
                activityName, scheduledEventId, null, null, error, null, null, null, null);
    }

    /**
     * An accepted complete-workflow command.
     *
     * @param resultJson result JSON; may be null
     * @return draft
     */
    public static NewHistoryEvent workflowCompleted(String resultJson) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_COMPLETED, null, null, null, resultJson, null, null, null, null, null);
    }

    /**
     * An accepted fail-workflow command.
     *
     * @param error failure text
     * @return draft
     */
    public static NewHistoryEvent workflowFailed(String error) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_FAILED, null, null, null, null, error, null, null, null, null);
    }

    /**
     * An accepted start-timer command. The fire time is the engine clock.
     *
     * @param timerId deterministic timer id
     * @param durationMillis duration from the command
     * @param fireAt engine clock plus the duration; not null
     * @return draft
     */
    public static NewHistoryEvent timerStarted(String timerId, long durationMillis, java.time.Instant fireAt) {
        return new NewHistoryEvent(HistoryEventType.TIMER_STARTED,
                null, null, null, null, null, null, durationMillis, timerId, fireAt);
    }

    /**
     * A timer reached its fire time.
     *
     * @param timerId timer id copied from the started event
     * @param startedEventId {@code TIMER_STARTED} event id
     * @return draft
     */
    public static NewHistoryEvent timerFired(String timerId, long startedEventId) {
        return new NewHistoryEvent(HistoryEventType.TIMER_FIRED,
                null, startedEventId, null, null, null, null, null, timerId, null);
    }

    /**
     * A client signal accepted under the instance lock.
     *
     * @param name signal name
     * @param payloadJson JSON body; not logged at INFO
     * @return draft
     */
    public static NewHistoryEvent signal(String name, String payloadJson) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_SIGNALED,
                null, null, null, payloadJson, null, null, null, name, null);
    }
}
