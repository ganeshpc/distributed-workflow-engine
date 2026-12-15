package com.workflowengine.api.workflow;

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
 * sent one), and the result on {@code WORKFLOW_COMPLETED}; null otherwise
 * @param error failure text on failed or timed-out events and on
 * {@code WORKFLOW_FAILED}; null otherwise
 * @param timeoutMillis start-to-close timeout on {@code ACTIVITY_SCHEDULED};
 * null means no deadline, and it is null on every other event type
 */
public record HistoryEvent(
        long eventId,
        HistoryEventType eventType,
        String activityName,
        Long scheduledEventId,
        Integer attempt,
        String payloadJson,
        String error,
        Long timeoutMillis
) {
}
