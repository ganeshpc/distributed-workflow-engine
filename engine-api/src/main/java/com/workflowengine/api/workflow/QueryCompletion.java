package com.workflowengine.api.workflow;

import java.util.UUID;

/**
 * A worker's answer to one {@link QueryTask}, published on
 * {@code workflow.query.results}.
 *
 * <p>When {@code failure} is null, {@code resultJson} is the query handler's
 * return value (a string, or null). When {@code failure} is set the handler
 * did not answer: unknown query name, a handler that tried to schedule work,
 * or a replay failure. The engine appends nothing for either outcome.
 *
 * <p>Immutable. The result is not a history payload.
 *
 * @param requestId id from the {@link QueryTask}
 * @param workflowId execution id from the task
 * @param resultJson handler return value; null when {@code failure} is set or the handler returned null
 * @param failure failure text, or null when {@code resultJson} stands
 */
public record QueryCompletion(
        UUID requestId,
        UUID workflowId,
        String resultJson,
        String failure
) {
}
