package com.workflowengine.api.workflow;

import java.util.List;
import java.util.UUID;

/**
 * Worker response to one {@link WorkflowTask}, published on
 * {@code workflow.task.results}.
 *
 * <p>When {@code failure} is null, {@code commands} is the full list replay
 * produced from the first event, not only the new decisions. The engine
 * matches the leading commands with the recorded command events and appends
 * the rest. When {@code failure} is non-null the worker could not decide (for
 * example the decision code threw, or the workflow type is unknown); the
 * engine records {@code WORKFLOW_TASK_FAILED} and ignores {@code commands}.
 * A failure whose text starts with {@code UNSUPPORTED_VERSION} is recorded
 * with that cause. Any other failure text is {@code WORKER_FAILURE}.
 *
 * <p>The identity fields and {@code taskToken} must echo the task. A completion
 * whose token is unknown, stale, or reused is discarded and appends nothing,
 * including when the ids still name the outstanding attempt. Immutable.
 *
 * @param workflowId execution id from the task
 * @param scheduledEventId scheduling event id from the task
 * @param attempt attempt from the task
 * @param commands every command replay produced, in order; never null, possibly empty;
 * ignored when {@code failure} or {@code cacheMiss} is set
 * @param failure worker-side failure text, or null when the decision succeeded
 * @param taskToken token from the task; null is discarded by the engine
 * @param stickyQueue this worker's sticky workflow queue, or null to leave
 * stickiness unchanged; ignored when {@code cacheMiss} is true
 * @param cacheMiss true when the worker received a partial history and has no
 * cached prefix to append it to; the engine then redirects the same attempt
 * to the normal queue with full history and appends nothing
 */
public record WorkflowTaskCompletion(
        UUID workflowId,
        long scheduledEventId,
        int attempt,
        List<WorkflowCommand> commands,
        String failure,
        String taskToken,
        String stickyQueue,
        boolean cacheMiss
) {

    /**
     * Copies {@code commands}; a null list becomes empty.
     */
    public WorkflowTaskCompletion {
        commands = commands == null ? List.of() : List.copyOf(commands);
    }

    /**
     * A completion without a token.
     *
     * <p>The engine discards it. Exists so a caller that has not loaded the
     * token yet still compiles; production workers use the full constructor.
     *
     * @param workflowId execution id
     * @param scheduledEventId scheduling event id
     * @param attempt attempt
     * @param commands commands, or empty
     * @param failure failure text, or null
     */
    public WorkflowTaskCompletion(
            UUID workflowId,
            long scheduledEventId,
            int attempt,
            List<WorkflowCommand> commands,
            String failure
    ) {
        this(workflowId, scheduledEventId, attempt, commands, failure, null, null, false);
    }
}
