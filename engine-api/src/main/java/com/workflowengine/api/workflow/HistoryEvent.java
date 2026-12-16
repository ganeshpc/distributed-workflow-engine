package com.workflowengine.api.workflow;

import java.util.UUID;

/**
 * One recorded history event, as a worker sees it inside a {@link WorkflowTask}.
 *
 * <p>This is the replay input. Decision code reads only these fields; it does
 * not read the projection, clocks, or random values. Fields that do not apply
 * to an event type are null. JSON stays text, as everywhere in
 * {@code engine-api}.
 *
 * <p>Immutable value. Safe to share across threads.
 *
 * @param eventId monotonic id within the execution, starting at 1
 * @param eventType what was recorded; not null
 * @param activityName activity for {@code ACTIVITY_*} events; the change id
 * for {@code MARKER_RECORDED}; null otherwise
 * @param scheduledEventId for an activity result or timeout, the id of its
 * {@code ACTIVITY_SCHEDULED} event; for a workflow-task result or timeout, the
 * id of its {@code WORKFLOW_TASK_SCHEDULED} event; for {@code TIMER_FIRED}, the
 * id of its {@code TIMER_STARTED} event; null otherwise
 * @param attempt workflow-task attempt on {@code WORKFLOW_TASK_*} events, the
 * activity attempt on {@code ACTIVITY_*} events, or the chosen version on
 * {@code MARKER_RECORDED}; null otherwise
 * @param payloadJson workflow input on {@code WORKFLOW_ADMITTED}, activity output
 * on {@code ACTIVITY_COMPLETED} (and on {@code ACTIVITY_FAILED} when the worker
 * sent one), the result on {@code WORKFLOW_COMPLETED}, the JSON body on
 * {@code WORKFLOW_SIGNALED}, the child input on {@code CHILD_WORKFLOW_STARTED},
 * the child result on {@code CHILD_WORKFLOW_COMPLETED}, and the next run's input
 * on {@code WORKFLOW_CONTINUED_AS_NEW}; null otherwise
 * @param error failure text on failed or timed-out events, on {@code WORKFLOW_FAILED},
 * and on {@code CHILD_WORKFLOW_FAILED}; null otherwise
 * @param timeoutMillis start-to-close timeout on {@code ACTIVITY_SCHEDULED}, or
 * the timer duration on {@code TIMER_STARTED}; null means no deadline, and it is
 * null on every other event type
 * @param eventName timer id on {@code TIMER_STARTED} and {@code TIMER_FIRED},
 * or the signal name on {@code WORKFLOW_SIGNALED}; null otherwise
 * @param fireAtEpochMilli engine-clock fire time of {@code TIMER_STARTED},
 * epoch milliseconds; null otherwise. Workflow code must not branch on it
 * @param parentWorkflowId on {@code WORKFLOW_ADMITTED}, the parent run when this
 * execution is a child; null for a root run and on every other event type
 * @param relatedWorkflowId child run id on {@code CHILD_WORKFLOW_STARTED}, child
 * lineage id on {@code CHILD_WORKFLOW_COMPLETED} and {@code CHILD_WORKFLOW_FAILED},
 * the previous run on {@code WORKFLOW_ADMITTED} when this run was continued from
 * one, and the next run on {@code WORKFLOW_CONTINUED_AS_NEW}; null otherwise
 * @param workflowType child workflow type on {@code CHILD_WORKFLOW_STARTED}; null otherwise
 */
public record HistoryEvent(
        long eventId,
        HistoryEventType eventType,
        String activityName,
        Long scheduledEventId,
        Integer attempt,
        String payloadJson,
        String error,
        Long timeoutMillis,
        String eventName,
        Long fireAtEpochMilli,
        UUID parentWorkflowId,
        UUID relatedWorkflowId,
        String workflowType
) {

    /**
     * An event that names no timer, signal, or other run.
     *
     * <p>Exists so callers that predate Phases 17 and 19 keep compiling.
     * {@code eventName}, {@code fireAtEpochMilli}, the parent, the related run,
     * and the child workflow type are null.
     *
     * @param eventId monotonic id within the execution, starting at 1
     * @param eventType what was recorded; not null
     * @param activityName activity name, or the marker change id; null otherwise
     * @param scheduledEventId scheduling event this one answers; null otherwise
     * @param attempt task attempt, activity attempt, or marker version; null otherwise
     * @param payloadJson input, output, or result JSON; null otherwise
     * @param error failure text; null otherwise
     * @param timeoutMillis start-to-close timeout on an activity schedule; null otherwise
     */
    public HistoryEvent(
            long eventId,
            HistoryEventType eventType,
            String activityName,
            Long scheduledEventId,
            Integer attempt,
            String payloadJson,
            String error,
            Long timeoutMillis
    ) {
        this(eventId, eventType, activityName, scheduledEventId, attempt, payloadJson, error,
                timeoutMillis, null, null, null, null, null);
    }

    /**
     * A Phase 17 event that may name a timer or a signal and no other run.
     *
     * @param eventId monotonic id within the execution, starting at 1
     * @param eventType what was recorded; not null
     * @param activityName activity for {@code ACTIVITY_*} events; null otherwise
     * @param scheduledEventId scheduling event this one answers; null otherwise
     * @param attempt workflow-task or activity attempt; null otherwise
     * @param payloadJson input, output, result, or signal JSON; null otherwise
     * @param error failure text; null otherwise
     * @param timeoutMillis start-to-close timeout, or timer duration; null otherwise
     * @param eventName timer id or signal name; null otherwise
     * @param fireAtEpochMilli engine-clock fire time; null otherwise
     */
    public HistoryEvent(
            long eventId,
            HistoryEventType eventType,
            String activityName,
            Long scheduledEventId,
            Integer attempt,
            String payloadJson,
            String error,
            Long timeoutMillis,
            String eventName,
            Long fireAtEpochMilli
    ) {
        this(eventId, eventType, activityName, scheduledEventId, attempt, payloadJson, error,
                timeoutMillis, eventName, fireAtEpochMilli, null, null, null);
    }

    /**
     * A Phase 19 event that may name another run and is not a timer or a signal.
     *
     * @param eventId monotonic id within the execution, starting at 1
     * @param eventType what was recorded; not null
     * @param activityName activity name, or the marker change id; null otherwise
     * @param scheduledEventId scheduling event this one answers; null otherwise
     * @param attempt task attempt, activity attempt, or marker version; null otherwise
     * @param payloadJson input, output, result, or child JSON; null otherwise
     * @param error failure text; null otherwise
     * @param timeoutMillis start-to-close timeout on an activity schedule; null otherwise
     * @param parentWorkflowId parent run on a child's admission; null otherwise
     * @param relatedWorkflowId the other run this event names; null otherwise
     * @param workflowType child workflow type; null otherwise
     */
    public HistoryEvent(
            long eventId,
            HistoryEventType eventType,
            String activityName,
            Long scheduledEventId,
            Integer attempt,
            String payloadJson,
            String error,
            Long timeoutMillis,
            UUID parentWorkflowId,
            UUID relatedWorkflowId,
            String workflowType
    ) {
        this(eventId, eventType, activityName, scheduledEventId, attempt, payloadJson, error,
                timeoutMillis, null, null, parentWorkflowId, relatedWorkflowId, workflowType);
    }
}
