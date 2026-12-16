package com.workflowengine.api.workflow;

import java.util.List;
import java.util.UUID;

/**
 * Request that a worker decide the next step of one execution.
 *
 * <p>The engine publishes this on {@code workflow.tasks.<taskQueue>} after the
 * transaction that appended {@link HistoryEventType#WORKFLOW_TASK_SCHEDULED}
 * commits. The identity of the attempt is {@code (workflowId, scheduledEventId,
 * attempt)}. Since Phase 15 the completion must also echo {@code taskToken}.
 * A completion whose token is unknown, stale, or reused is discarded without
 * appending, even when those three ids are still the outstanding attempt.
 *
 * <p>{@code history} is oldest first and ends with the scheduling event.
 * On a normal queue it is the full history up to that event. On a sticky
 * queue ({@code partialHistory} true) it is only the events after the last
 * one that worker cached. Events appended after the scheduling event are not
 * included; the engine schedules another workflow task for them once this one
 * completes.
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
 * @param history recorded events, oldest first, ending with the scheduling event;
 * the full history, or only the new events when {@code partialHistory} is true; never null
 * @param taskToken opaque token for this attempt; null only for a decider unit
 * test that never completes the task
 * @param taskQueue workflow task queue this record was published to; null only
 * in that same decider-unit-test constructor
 * @param partialHistory true when {@code history} is only the events since the
 * sticky worker's last cached event
 */
public record WorkflowTask(
        UUID workflowId,
        String workflowType,
        int definitionVersion,
        long scheduledEventId,
        int attempt,
        String workflowInputJson,
        List<HistoryEvent> history,
        String taskToken,
        String taskQueue,
        boolean partialHistory
) {

    /**
     * Copies {@code history} so the record stays immutable.
     *
     * @throws NullPointerException if {@code history} is null
     */
    public WorkflowTask {
        history = List.copyOf(history);
    }

    /**
     * A task for replay tests that do not go through matching.
     *
     * <p>The token and queue are null and {@code partialHistory} is false.
     * The engine never publishes this shape.
     *
     * @param workflowId execution id
     * @param workflowType registered type
     * @param definitionVersion definition version
     * @param scheduledEventId scheduling event id
     * @param attempt task attempt
     * @param workflowInputJson workflow input JSON; never null
     * @param history full history ending at the scheduling event; never null
     */
    public WorkflowTask(
            UUID workflowId,
            String workflowType,
            int definitionVersion,
            long scheduledEventId,
            int attempt,
            String workflowInputJson,
            List<HistoryEvent> history
    ) {
        this(workflowId, workflowType, definitionVersion, scheduledEventId, attempt, workflowInputJson,
                history, null, null, false);
    }

    /**
     * The same attempt with the history the decider should replay.
     *
     * <p>A sticky worker uses this after it has appended {@code fullHistory}
     * to its cache. {@code partialHistory} is false on the result so the
     * decider cannot tell the delivery was partial.
     *
     * @param fullHistory every event from the first through the scheduling event; not null
     * @return a copy whose history is {@code fullHistory}
     */
    public WorkflowTask withHistory(List<HistoryEvent> fullHistory) {
        return new WorkflowTask(workflowId, workflowType, definitionVersion, scheduledEventId, attempt,
                workflowInputJson, fullHistory, taskToken, taskQueue, false);
    }
}
