package com.workflowengine.api.workflow;

import java.util.List;
import java.util.UUID;

/**
 * Request that a worker decide the next step of one execution.
 *
 * <p>The engine publishes this on {@code workflow.tasks} after the transaction
 * that appended {@link HistoryEventType#WORKFLOW_TASK_SCHEDULED} commits. The
 * identity is {@code (workflowId, scheduledEventId, attempt)}. A completion
 * must echo all three. A completion for a task that is no longer outstanding
 * (completed, failed, or timed out) is discarded without appending.
 *
 * <p>{@code history} holds every event up to and including the scheduling
 * event, oldest first. Events appended after it (for example a result that
 * arrived while this task was outstanding) are not included; the engine
 * schedules another workflow task for them once this one completes.
 *
 * <p>Delivery is at-least-once. A redelivered or republished task yields the
 * same commands because decision code is deterministic. Immutable.
 *
 * @param workflowId execution id
 * @param workflowType registered type, for example {@code ORDER}; selects the decider
 * @param definitionVersion version copied at admission; deciders reject a version they do not know
 * @param scheduledEventId id of the {@code WORKFLOW_TASK_SCHEDULED} event
 * @param attempt 1 for a new task; incremented by each failure or timeout retry
 * @param workflowInputJson input JSON re-serialized from the instance row; never null
 * @param history recorded events, oldest first, ending with the scheduling event; never null
 */
public record WorkflowTask(
        UUID workflowId,
        String workflowType,
        int definitionVersion,
        long scheduledEventId,
        int attempt,
        String workflowInputJson,
        List<HistoryEvent> history
) {

    /**
     * Copies {@code history} so the record stays immutable.
     *
     * @throws NullPointerException if {@code history} is null
     */
    public WorkflowTask {
        history = List.copyOf(history);
    }
}
