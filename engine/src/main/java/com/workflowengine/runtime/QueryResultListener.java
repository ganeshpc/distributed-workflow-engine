package com.workflowengine.runtime;

import com.workflowengine.api.workflow.QueryCompletion;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Delivers a query reply to the HTTP thread that is waiting for it.
 *
 * <p>Runs on the engine's Kafka listener for {@code workflow.query.results},
 * which is not the workflow-task consumer and not the activity-result
 * consumer. The dispatcher completes an in-memory future. This listener
 * appends nothing. A payload that is not a {@link QueryCompletion} is skipped
 * by the consumer error handler. A reply whose request id is no longer waiting
 * is ignored. The group id contains the shard owner id, so every engine
 * receives every reply and only the process that is waiting completes it.
 *
 * <p>Spring singleton. One consumer group for this process. A query does not
 * take a shard lease.
 */
@Component
@RequiredArgsConstructor
public class QueryResultListener {

    private final QueryDispatcher queries;

    /**
     * Hands one reply to {@link QueryDispatcher#complete}.
     *
     * @param completion reply Spring Kafka deserialized; not null when the method is invoked
     */
    @KafkaListener(
            topics = "${workflow.dispatch.query-results-topic:workflow.query.results}",
            groupId = "${workflow.dispatch.query-results-group:workflow-engine-query-results}"
    )
    public void onResult(QueryCompletion completion) {
        queries.complete(completion);
    }
}
