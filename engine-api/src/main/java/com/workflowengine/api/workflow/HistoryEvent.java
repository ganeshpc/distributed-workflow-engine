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
 * id of its {@code WORKFLOW_TASK_SCHEDULED} event; null otherwise
 * @param attempt workflow-task attempt on {@code WORKFLOW_TASK_*} events, the
 * activity attempt on {@code ACTIVITY_*} events, or the chosen version on
 * {@code MARKER_RECORDED}; null otherwise
 * @param payloadJson workflow input on {@code WORKFLOW_ADMITTED}, activity output
 * on {@code ACTIVITY_COMPLETED} (and on {@code ACTIVITY_FAILED} when the worker
 * sent one), the result on {@code WORKFLOW_COMPLETED}, the child input on
 * {@code CHILD_WORKFLOW_STARTED}, the child result on {@code CHILD_WORKFLOW_COMPLETED},
 * and the next run's input on {@code WORKFLOW_CONTINUED_AS_NEW}; null otherwise
 * @param error failure text on failed or timed-out events, on {@code WORKFLOW_FAILED},
 * and on {@code CHILD_WORKFLOW_FAILED}; null otherwise
 * @param timeoutMillis start-to-close timeout on {@code ACTIVITY_SCHEDULED};
 * null means no deadline, and it is null on every other event type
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
        UUID parentWorkflowId,
        UUID relatedWorkflowId,
        String workflowType
) {

    /**
     * An event that names no other run.
     *
     * <p>Markers and the events Phase 18 recorded use this shape. The parent,
     * the related run, and the child workflow type are null. Child and
     * continue-as-new events use the canonical constructor.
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
                timeoutMillis, null, null, null);
    }
}
