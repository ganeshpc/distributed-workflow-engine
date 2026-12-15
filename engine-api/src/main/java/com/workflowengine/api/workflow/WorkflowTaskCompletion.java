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
 * <p>The identity fields must echo the task. A completion for a task that is
 * no longer outstanding is discarded. Immutable.
 *
 * @param workflowId execution id from the task
 * @param scheduledEventId scheduling event id from the task
 * @param attempt attempt from the task
 * @param commands every command replay produced, in order; never null, possibly empty
 * @param failure worker-side failure text, or null when the decision succeeded
 */
public record WorkflowTaskCompletion(
        UUID workflowId,
        long scheduledEventId,
        int attempt,
        List<WorkflowCommand> commands,
        String failure
) {

    /**
     * Copies {@code commands}; a null list becomes empty.
     */
    public WorkflowTaskCompletion {
        commands = commands == null ? List.of() : List.copyOf(commands);
    }
}
