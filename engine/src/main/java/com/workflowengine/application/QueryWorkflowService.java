package com.workflowengine.application;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.QueryCompletion;
import com.workflowengine.api.workflow.QueryTask;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.runtime.QueryDispatcher;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

/**
 * Asks a worker to replay an execution and run a named query handler.
 *
 * <p>Phase 17. Reads history, publishes a query task, and waits. Does not
 * append an event and does not lock the instance, so it does not block a
 * workflow task. {@code GET} remains the projection read. The query payload
 * and the result are not logged at INFO.
 *
 * <p>Runs on the HTTP request thread. A missing worker answer becomes
 * {@link QueryTimeoutException}. An unknown id becomes
 * {@link WorkflowNotFoundException}, including an unknown query name reported
 * by the worker. Phase 21: a query does not take a shard lease and may run
 * on any server. It still appends nothing.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class QueryWorkflowService {

    private final WorkflowInstanceRepository instances;
    private final WorkflowHistory history;
    private final QueryDispatcher dispatcher;

    /**
     * Replays {@code workflowId} on a worker and returns the handler's string.
     *
     * @param workflowId execution id
     * @param name query name, 1..128 characters
     * @param payloadJson JSON text for the handler; null when the caller sent no body
     * @return the handler's return value; may be null
     * @throws BadWorkflowRequestException when the name is invalid
     * @throws WorkflowNotFoundException when the id is unknown or the worker reports an unknown query
     * @throws QueryTimeoutException when no worker answers in time
     * @throws QueryUnavailableException when the query cannot be published
     * @throws IllegalStateException when the handler fails or tries to schedule work
     */
    public String query(UUID workflowId, String name, String payloadJson) {
        if (name == null || name.isBlank() || name.length() > SignalWorkflowService.MAX_NAME_LENGTH) {
            throw new BadWorkflowRequestException("query name is required (1..128 chars)");
        }
        WorkflowInstanceEntity instance = instances.findById(workflowId)
                .orElseThrow(() -> new WorkflowNotFoundException(workflowId));
        List<HistoryEvent> events = history.readApi(workflowId);
        QueryTask task = new QueryTask(
                UUID.randomUUID(),
                instance.getId(),
                instance.getType(),
                instance.getDefinitionVersion(),
                instance.getInputJson(),
                events,
                name,
                payloadJson,
                instance.getTaskQueue()
        );
        QueryCompletion completion = dispatcher.ask(task);
        if (completion.failure() != null) {
            if (completion.failure().startsWith("UNKNOWN_QUERY")) {
                throw new WorkflowNotFoundException(workflowId);
            }
            log.warn("query failed workflowId={} name={} failure={}", workflowId, name, completion.failure());
            throw new IllegalStateException("query failed");
        }
        return completion.resultJson();
    }
}
