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
 * @param activityName activity for {@code ACTIVITY_*} events; null otherwise
 * @param scheduledEventId for an activity result or timeout, the id of its
 * {@code ACTIVITY_SCHEDULED} event; for a workflow-task result or timeout, the
 * id of its {@code WORKFLOW_TASK_SCHEDULED} event; for {@code TIMER_FIRED}, the
 * id of its {@code TIMER_STARTED} event; null otherwise
 * @param attempt workflow-task attempt on {@code WORKFLOW_TASK_*} events, or the
 * activity attempt on {@code ACTIVITY_*} events; null otherwise
 * @param payloadJson workflow input on {@code WORKFLOW_ADMITTED}, activity output
 * on {@code ACTIVITY_COMPLETED} (and on {@code ACTIVITY_FAILED} when the worker
 * sent one), the result on {@code WORKFLOW_COMPLETED}, and the JSON body on
 * {@code WORKFLOW_SIGNALED}; null otherwise
 * @param error failure text on failed or timed-out events and on
 * {@code WORKFLOW_FAILED}; null otherwise
 * @param timeoutMillis start-to-close timeout on {@code ACTIVITY_SCHEDULED},
 * or the timer duration on {@code TIMER_STARTED}; null means no deadline
 * @param eventName timer id on {@code TIMER_STARTED} and {@code TIMER_FIRED},
 * or the signal name on {@code WORKFLOW_SIGNALED}; null otherwise
 * @param fireAtEpochMilli engine-clock fire time of {@code TIMER_STARTED},
 * epoch milliseconds; null otherwise. Workflow code must not branch on it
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
        Long fireAtEpochMilli
) {

    /**
     * An event that is not a timer or a signal.
     *
     * <p>Exists so callers that predate Phase 17 keep compiling. {@code eventName}
     * and {@code fireAtEpochMilli} are null.
     *
     * @param eventId monotonic id within the execution, starting at 1
     * @param eventType what was recorded; not null
     * @param activityName activity for {@code ACTIVITY_*} events; null otherwise
     * @param scheduledEventId scheduling event this one answers; null otherwise
     * @param attempt workflow-task or activity attempt; null otherwise
     * @param payloadJson input, output, or result JSON; null otherwise
     * @param error failure text; null otherwise
     * @param timeoutMillis start-to-close timeout; null otherwise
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
        this(eventId, eventType, activityName, scheduledEventId, attempt, payloadJson, error, timeoutMillis,
                null, null);
    }
}
