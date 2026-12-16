package com.workflowengine.runtime;

import com.workflowengine.api.workflow.QueryCompletion;
import com.workflowengine.api.workflow.QueryTask;
import com.workflowengine.application.QueryTimeoutException;
import com.workflowengine.application.QueryUnavailableException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Correlates a query request with the worker's reply.
 *
 * <p>The HTTP thread publishes a {@link QueryTask} and waits up to
 * {@code workflow.query.timeout-ms}. The Kafka listener completes the same
 * future. The wait does not hold a database lock and does not run on the
 * workflow-task consumer, so a query cannot block a workflow task in this
 * process. A missing reply removes the future and the caller gets
 * {@link QueryTimeoutException}. A late reply is ignored. The payload and the
 * result are not logged here.
 *
 * <p>Process-wide singleton. The map is the only state. A restart drops
 * in-flight waiters; those HTTP calls fail and the client can retry. Nothing
 * was appended.
 */
@Component
public class QueryDispatcher {

    private final TaskPublisher publisher;
    private final long timeoutMs;
    private final ConcurrentHashMap<UUID, CompletableFuture<QueryCompletion>> pending = new ConcurrentHashMap<>();

    /**
     * Builds the dispatcher.
     *
     * @param publisher query-task sender
     * @param timeoutMs bound on the HTTP wait, in milliseconds; values below 1 are treated as 1
     */
    public QueryDispatcher(
            TaskPublisher publisher,
            @Value("${workflow.query.timeout-ms:3000}") long timeoutMs
    ) {
        this.publisher = publisher;
        this.timeoutMs = Math.max(timeoutMs, 1);
    }

    /**
     * Publishes {@code task} and waits for the matching completion.
     *
     * <p>Runs on the HTTP request thread. Does not append history.
     *
     * @param task query request; not null, with a unique {@code requestId}
     * @return the worker's completion
     * @throws QueryTimeoutException when no completion arrives within the configured bound
     * @throws QueryUnavailableException when the publish fails or the wait is interrupted
     */
    public QueryCompletion ask(QueryTask task) {
        CompletableFuture<QueryCompletion> future = new CompletableFuture<>();
        pending.put(task.requestId(), future);
        try {
            publisher.publishQuery(task);
        } catch (RuntimeException ex) {
            pending.remove(task.requestId(), future);
            throw new QueryUnavailableException();
        }
        try {
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (TimeoutException ex) {
            pending.remove(task.requestId(), future);
            throw new QueryTimeoutException();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            pending.remove(task.requestId(), future);
            throw new QueryUnavailableException();
        } catch (ExecutionException ex) {
            pending.remove(task.requestId(), future);
            throw new QueryUnavailableException();
        }
    }

    /**
     * Completes the waiter for {@code completion}, if the HTTP call is still waiting.
     *
     * <p>Called on the Kafka listener thread. A duplicate or late completion is ignored.
     *
     * @param completion worker reply; ignored when null or when the request id is unknown
     */
    public void complete(QueryCompletion completion) {
        if (completion == null || completion.requestId() == null) {
            return;
        }
        CompletableFuture<QueryCompletion> future = pending.remove(completion.requestId());
        if (future != null) {
            future.complete(completion);
        }
    }
}
