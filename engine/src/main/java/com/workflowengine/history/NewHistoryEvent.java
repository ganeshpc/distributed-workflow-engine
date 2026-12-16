package com.workflowengine.history;

import com.workflowengine.api.workflow.HistoryEventType;

import java.time.Instant;
import java.util.UUID;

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
 * marker version on {@code MARKER_RECORDED}, or the final attempt on an
 * activity result when Phase 23 retried it; null on an activity event keeps
 * the projection row's current attempt
 * @param payloadJson input, activity output, workflow result, signal body, child input, or next-run input
 * @param error failure text
 * @param detail human-readable explanation, not replayed
 * @param timeoutMillis start-to-close timeout on {@code ACTIVITY_SCHEDULED}, or the
 * timer duration on {@code TIMER_STARTED}
 * @param eventName timer id or signal name; null when the event has neither
 * @param fireAt engine-clock fire time of {@code TIMER_STARTED}; null otherwise
 * @param parentWorkflowId parent run on a child's {@code WORKFLOW_ADMITTED}; null otherwise
 * @param relatedWorkflowId the other run this event names; null when it has no link
 * @param workflowType child type on {@code CHILD_WORKFLOW_STARTED}; null otherwise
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
        Instant fireAt,
        UUID parentWorkflowId,
        UUID relatedWorkflowId,
        String workflowType
) {

    /**
     * Admission of a root run. Always the first event.
     *
     * @param inputJson workflow input JSON
     * @return draft
     */
    public static NewHistoryEvent admitted(String inputJson) {
        return admitted(inputJson, null, null);
    }

    /**
     * Admission that records a parent, a previous run, or both.
     *
     * <p>A child sets {@code parentWorkflowId}. A continue-as-new run sets
     * {@code continuedFrom} as {@code relatedWorkflowId}. A continued child sets both.
     *
     * @param inputJson workflow input JSON
     * @param parentWorkflowId parent run, or null
     * @param continuedFrom previous run, or null
     * @return draft
     */
    public static NewHistoryEvent admitted(String inputJson, UUID parentWorkflowId, UUID continuedFrom) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_ADMITTED,
                null, null, null, inputJson, null, null, null, null, null, parentWorkflowId, continuedFrom, null);
    }

    /**
     * A workflow task with the given attempt.
     *
     * @param attempt 1 for a new task, higher for a retry
     * @return draft
     */
    public static NewHistoryEvent workflowTaskScheduled(int attempt) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TASK_SCHEDULED,
                null, null, attempt, null, null, null, null, null, null, null, null, null);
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
                null, scheduledEventId, attempt, null, null, null, null, null, null, null, null, null);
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
                null, scheduledEventId, attempt, null, cause, detail, null, null, null, null, null, null);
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
                null, scheduledEventId, attempt, null, null, null, null, null, null, null, null, null);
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
                activityName, null, null, null, null, null, timeoutMillis, null, null, null, null, null);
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
        return activityCompleted(activityName, scheduledEventId, outputJson, null);
    }

    /**
     * The activity returned success on {@code attempt}.
     *
     * <p>Phase 23 passes the final attempt. Null leaves the projection's
     * current attempt in place, which is 1 when the activity was not retried.
     *
     * @param activityName activity that ran
     * @param scheduledEventId its {@code ACTIVITY_SCHEDULED} id
     * @param outputJson its output JSON
     * @param attempt final attempt; null keeps the projection value
     * @return draft
     */
    public static NewHistoryEvent activityCompleted(
            String activityName, Long scheduledEventId, String outputJson, Integer attempt) {
        return new NewHistoryEvent(HistoryEventType.ACTIVITY_COMPLETED,
                activityName, scheduledEventId, attempt, outputJson, null, null, null, null, null, null, null, null);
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
        return activityFailed(activityName, scheduledEventId, outputJson, error, null);
    }

    /**
     * The activity's final attempt failed.
     *
     * @param activityName activity that ran
     * @param scheduledEventId its {@code ACTIVITY_SCHEDULED} id
     * @param outputJson optional output JSON; may be null
     * @param error failure text
     * @param attempt final attempt; null keeps the projection value
     * @return draft
     */
    public static NewHistoryEvent activityFailed(
            String activityName, Long scheduledEventId, String outputJson, String error, Integer attempt) {
        return new NewHistoryEvent(HistoryEventType.ACTIVITY_FAILED,
                activityName, scheduledEventId, attempt, outputJson, error, null, null, null, null, null, null, null);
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
        return activityTimedOut(activityName, scheduledEventId, error, null);
    }

    /**
     * The activity's final attempt passed a deadline.
     *
     * @param activityName activity that timed out
     * @param scheduledEventId its {@code ACTIVITY_SCHEDULED} id
     * @param error {@code TIMED_OUT} or {@code HEARTBEAT_TIMEOUT}
     * @param attempt final attempt; null keeps the projection value
     * @return draft
     */
    public static NewHistoryEvent activityTimedOut(String activityName, Long scheduledEventId, String error, Integer attempt) {
        return new NewHistoryEvent(HistoryEventType.ACTIVITY_TIMED_OUT,
                activityName, scheduledEventId, attempt, null, error, null, null, null, null, null, null, null);
    }

    /**
     * An accepted complete-workflow command.
     *
     * @param resultJson result JSON; may be null
     * @return draft
     */
    public static NewHistoryEvent workflowCompleted(String resultJson) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_COMPLETED,
                null, null, null, resultJson, null, null, null, null, null, null, null, null);
    }

    /**
     * An accepted fail-workflow command.
     *
     * @param error failure text
     * @return draft
     */
    public static NewHistoryEvent workflowFailed(String error) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_FAILED,
                null, null, null, null, error, null, null, null, null, null, null, null);
    }

    /**
     * An accepted start-timer command. The fire time is the engine clock.
     *
     * @param timerId deterministic timer id
     * @param durationMillis duration from the command
     * @param fireAt engine clock plus the duration; not null
     * @return draft
     */
    public static NewHistoryEvent timerStarted(String timerId, long durationMillis, Instant fireAt) {
        return new NewHistoryEvent(HistoryEventType.TIMER_STARTED,
                null, null, null, null, null, null, durationMillis, timerId, fireAt, null, null, null);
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
                null, startedEventId, null, null, null, null, null, timerId, null, null, null, null);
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
                null, null, null, payloadJson, null, null, null, name, null, null, null, null);
    }

    /**
     * An accepted start-child command. The child run is admitted in the same transaction.
     *
     * @param workflowType child workflow type; not blank
     * @param childWorkflowId child run id the engine assigned or the command named
     * @param inputJson child input JSON
     * @return draft
     */
    public static NewHistoryEvent childStarted(String workflowType, UUID childWorkflowId, String inputJson) {
        return new NewHistoryEvent(HistoryEventType.CHILD_WORKFLOW_STARTED,
                null, null, null, inputJson, null, null, null, null, null, null, childWorkflowId, workflowType);
    }

    /**
     * The child lineage completed. Appended to the parent in the child's close transaction.
     *
     * @param childLineageId lineage id the parent recorded when it started the child
     * @param resultJson child's result JSON; may be null
     * @return draft
     */
    public static NewHistoryEvent childCompleted(UUID childLineageId, String resultJson) {
        return new NewHistoryEvent(HistoryEventType.CHILD_WORKFLOW_COMPLETED,
                null, null, null, resultJson, null, null, null, null, null, null, childLineageId, null);
    }

    /**
     * The child lineage failed or compensated. Appended to the parent in the child's close transaction.
     *
     * @param childLineageId lineage id the parent recorded when it started the child
     * @param error child's failure text; not blank
     * @return draft
     */
    public static NewHistoryEvent childFailed(UUID childLineageId, String error) {
        return new NewHistoryEvent(HistoryEventType.CHILD_WORKFLOW_FAILED,
                null, null, null, null, error, null, null, null, null, null, childLineageId, null);
    }

    /**
     * An accepted continue-as-new command. The next run is admitted in the same transaction.
     *
     * @param nextWorkflowId new run id
     * @param inputJson input passed to that run
     * @return draft
     */
    public static NewHistoryEvent continuedAsNew(UUID nextWorkflowId, String inputJson) {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_CONTINUED_AS_NEW,
                null, null, null, inputJson, null, null, null, null, null, null, nextWorkflowId, null);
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
        return new NewHistoryEvent(HistoryEventType.MARKER_RECORDED,
                changeId, null, version, null, null, null, null, null, null, null, null, null);
    }

    /**
     * A client cancel request. Does not close the execution.
     *
     * @return draft
     */
    public static NewHistoryEvent cancelRequested() {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_CANCEL_REQUESTED,
                null, null, null, null, null, null, null, null, null, null, null, null);
    }

    /**
     * The workflow closed itself as canceled.
     *
     * @return draft
     */
    public static NewHistoryEvent workflowCanceled() {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_CANCELED,
                null, null, null, null, null, null, null, null, null, null, null, null);
    }

    /**
     * A client terminated the execution. This is the last event.
     *
     * @return draft
     */
    public static NewHistoryEvent workflowTerminated() {
        return new NewHistoryEvent(HistoryEventType.WORKFLOW_TERMINATED,
                null, null, null, null, null, null, null, null, null, null, null, null);
    }
}
