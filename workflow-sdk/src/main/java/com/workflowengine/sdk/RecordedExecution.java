package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;

import java.util.List;

/**
 * A workflow history stored as JSON for {@link WorkflowReplayer}.
 *
 * <p>The file is the execution a test recorded: workflow type, definition
 * version, input JSON, and the history events in engine order. Jackson 3
 * reads it into this record. It is not a live task; the replayer wraps it in
 * a {@code WorkflowTask} and runs a workflow class against it.
 *
 * <p>Immutable. A missing type, input, or history is rejected so a truncated
 * file fails the test instead of replaying nothing.
 *
 * @param workflowType workflow type, for example {@code ORDER}; not blank
 * @param definitionVersion definition version copied onto the synthetic task
 * @param workflowInputJson workflow input JSON text; not null
 * @param history recorded events, oldest first; not empty
 */
public record RecordedExecution(
        String workflowType,
        int definitionVersion,
        String workflowInputJson,
        List<HistoryEvent> history
) {

    /**
     * Copies {@code history} and rejects a truncated recording.
     *
     * @throws IllegalArgumentException if the type, input, or history is missing
     */
    public RecordedExecution {
        if (workflowType == null || workflowType.isBlank()) {
            throw new IllegalArgumentException("workflowType is required");
        }
        if (workflowInputJson == null) {
            throw new IllegalArgumentException("workflowInputJson is required");
        }
        if (history == null || history.isEmpty()) {
            throw new IllegalArgumentException("history is required");
        }
        history = List.copyOf(history);
    }
}
