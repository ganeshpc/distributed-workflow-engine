package com.workflowengine.runtime;

import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import lombok.RequiredArgsConstructor;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Applies a worker's decision for one workflow task.
 *
 * <p>Runs on the engine's Kafka listener thread for
 * {@code workflow.task.results}. The consumer group id contains this server's
 * owner id ({@code workflow-engine-workflow-tasks-} plus that id). Spring Kafka deserializes the
 * JSON value into {@link WorkflowTaskCompletion} first; a value that is not
 * that record is logged and skipped by the consumer error handler.
 * {@link WorkflowExecutor#onWorkflowTaskCompleted} decides whether the task is
 * still outstanding and whether its commands match history. Database failures
 * propagate so the record is redelivered and re-checked.
 *
 * <p>Spring singleton. The group id includes this server's owner id, so a second
 * history server receives its own copy. A completion for a shard this process
 * does not hold is acknowledged and not appended.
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
            groupId = "${workflow.dispatch.workflow-task-results-group:workflow-engine-workflow-tasks-${workflow.shard.owner-id}}"
    )
    public void onResult(WorkflowTaskCompletion completion) {
        executor.onWorkflowTaskCompleted(completion);
    }
}
