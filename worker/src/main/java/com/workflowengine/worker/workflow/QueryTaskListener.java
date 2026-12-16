package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.QueryCompletion;
import com.workflowengine.api.workflow.QueryTask;
import com.workflowengine.api.workflow.WorkflowTask;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Replays one execution and runs a named query handler.
 *
 * <p>Phase 17. Subscribes to {@code workflow.queries.<queue>} for the workflow
 * queues this worker serves, not its sticky queue. The task carries full
 * history. The listener thread is not the workflow-task consumer, so a query
 * does not block a workflow task on this process. The workflow function runs
 * on a {@code workflow-sdk-} thread from the shared pool. The completion is
 * published on {@code workflow.query.results}. Nothing is appended.
 *
 * <p>An unknown type or query name is a failure completion. The query payload
 * and the result are not logged. Spring singleton.
 */
@Component
@Slf4j
public class QueryTaskListener {

    private final Map<String, WorkflowDecider> byType;
    private final KafkaTemplate<String, QueryCompletion> kafka;
    private final String resultsTopic;

    /**
     * Indexes deciders by workflow type.
     *
     * @param deciders every decider bean
     * @param kafka reply producer
     * @param resultsTopic {@code workflow.query.results}
     * @throws IllegalStateException if two deciders share a workflow type
     */
    public QueryTaskListener(
            List<WorkflowDecider> deciders,
            KafkaTemplate<String, QueryCompletion> kafka,
            @Value("${workflow.dispatch.query-results-topic:workflow.query.results}") String resultsTopic
    ) {
        Map<String, WorkflowDecider> map = new HashMap<>();
        for (WorkflowDecider decider : deciders) {
            if (map.put(decider.workflowType(), decider) != null) {
                throw new IllegalStateException("duplicate decider for workflow type " + decider.workflowType());
            }
        }
        this.byType = Map.copyOf(map);
        this.kafka = kafka;
        this.resultsTopic = resultsTopic;
    }

    /**
     * Handles one query task.
     *
     * @param task deserialized task; not null when Spring Kafka invokes this method
     */
    @KafkaListener(
            topics = "#{@workerTaskQueues.queryTopics()}",
            groupId = "${workflow.worker.query-consumer-group:workflow-worker-queries}"
    )
    public void onQuery(QueryTask task) {
        QueryCompletion completion = answer(task);
        publish(completion);
        log.info("query answered workflowId={} type={} name={} failure={}",
                task.workflowId(), task.workflowType(), task.queryName(), completion.failure());
    }

    /**
     * Runs the decider's query. A missing decider or an exception becomes a failure.
     *
     * @param task query task
     * @return completion to publish; never null
     */
    QueryCompletion answer(QueryTask task) {
        WorkflowDecider decider = byType.get(task.workflowType());
        if (decider == null) {
            return new QueryCompletion(task.requestId(), task.workflowId(), null,
                    "UNKNOWN_WORKFLOW_TYPE:" + task.workflowType());
        }
        if (task.history() == null || task.history().isEmpty()) {
            return new QueryCompletion(task.requestId(), task.workflowId(), null, "QUERY_FAILED");
        }
        WorkflowTask replay = new WorkflowTask(
                task.workflowId(),
                task.workflowType(),
                task.definitionVersion(),
                task.history().getLast().eventId(),
                1,
                task.workflowInputJson(),
                task.history()
        );
        try {
            String result = decider.answerQuery(replay, task.queryName(), task.queryPayloadJson());
            return new QueryCompletion(task.requestId(), task.workflowId(), result, null);
        } catch (RuntimeException ex) {
            String message = ex.getMessage();
            String failure = message == null || message.isBlank() ? "QUERY_FAILED" : message;
            log.warn("query failed workflowId={} type={} name={}",
                    task.workflowId(), task.workflowType(), task.queryName());
            return new QueryCompletion(task.requestId(), task.workflowId(), null, failure);
        }
    }

    private void publish(QueryCompletion completion) {
        try {
            kafka.send(resultsTopic, completion.workflowId().toString(), completion).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted publishing query result", ex);
        } catch (Exception ex) {
            throw new IllegalStateException("query result publish failed workflowId=" + completion.workflowId(), ex);
        }
    }
}
