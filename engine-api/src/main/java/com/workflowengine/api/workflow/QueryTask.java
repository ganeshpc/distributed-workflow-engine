package com.workflowengine.api.workflow;

import java.util.List;
import java.util.UUID;

/**
 * A request that a worker replay one execution and run a named query handler.
 *
 * <p>Phase 17. The engine publishes this on {@code workflow.queries.<queue>}
 * after reading history. It appends nothing. {@code history} is the full
 * execution log, oldest first, not a sticky suffix, so any worker that serves
 * the queue can answer. {@code requestId} correlates the
 * {@link QueryCompletion}. It is not a workflow-task token and it does not
 * name an outstanding attempt.
 *
 * <p>Immutable. The payload is not logged by the engine or the worker at INFO.
 *
 * @param requestId correlation id; not null
 * @param workflowId execution id; not null
 * @param workflowType registered type; not null
 * @param definitionVersion version copied at admission
 * @param workflowInputJson workflow input JSON; not null
 * @param history full recorded history, oldest first; never null
 * @param queryName handler name; not blank
 * @param queryPayloadJson JSON text passed to the handler; null when the caller sent no body
 * @param taskQueue workflow task queue the execution was admitted on; the query topic is this queue
 */
public record QueryTask(
        UUID requestId,
        UUID workflowId,
        String workflowType,
        int definitionVersion,
        String workflowInputJson,
        List<HistoryEvent> history,
        String queryName,
        String queryPayloadJson,
        String taskQueue
) {

    /**
     * Copies {@code history}.
     *
     * @throws NullPointerException if {@code history} is null
     */
    public QueryTask {
        history = List.copyOf(history);
    }
}
