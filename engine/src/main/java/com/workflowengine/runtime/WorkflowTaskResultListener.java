package com.workflowengine.runtime;

import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Applies a worker's decision for one workflow task.
 *
 * <p>Runs on the engine's Kafka listener thread for
 * {@code workflow.task.results}, consumer group
 * {@code workflow-engine-workflow-task-results}. Spring Kafka deserializes the
 * JSON value into {@link WorkflowTaskCompletion} first; a value that is not
 * that record is logged and skipped by the consumer error handler.
 * {@link WorkflowExecutor#onWorkflowTaskCompleted} decides whether the task is
 * still outstanding and whether its commands match history. Database failures
 * propagate so the record is redelivered and re-checked.
 *
 * <p>Spring singleton. One engine replica is supported until Phase 21.
 */
@Component
@RequiredArgsConstructor
public class WorkflowTaskResultListener {

    private final WorkflowExecutor executor;

    /**
     * Consumes one workflow-task result.
     *
     * @param completion decoded result; not null
     */
    @KafkaListener(
            topics = "${workflow.dispatch.workflow-task-results-topic:workflow.task.results}",
            groupId = "${workflow.dispatch.workflow-task-results-group:workflow-engine-workflow-task-results}"
    )
    public void onResult(WorkflowTaskCompletion completion) {
        executor.onWorkflowTaskCompleted(completion);
    }
}
