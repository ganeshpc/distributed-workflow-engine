package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import com.workflowengine.sdk.UnsupportedWorkflowVersion;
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
 * Consumes one workflow task, replays it through the decider for its type, and
 * publishes the commands.
 *
 * <p>The decision is deterministic and has no side effects, so unlike
 * {@link com.workflowengine.worker.TaskListener} there is no completion store:
 * a redelivered or republished task is simply decided again and yields the same
 * commands, and the engine discards a completion for a task that is no longer
 * outstanding. An unknown workflow type or a decider exception is reported as a
 * failure completion ({@code UNKNOWN_WORKFLOW_TYPE:} or
 * {@code DECIDER_EXCEPTION:}). A failure whose text starts with
 * {@code UNSUPPORTED_VERSION} is forwarded unchanged so the engine records that
 * cause. Either way the engine records {@code WORKFLOW_TASK_FAILED} and retries.
 *
 * <p>Runs on the Kafka listener thread for {@code workflow.tasks}, consumer
 * group {@code workflow-worker-workflow-tasks}, separate from the activity
 * listener so a long activity does not delay decisions. The listener blocks
 * until the decider returns. The ORDER function itself runs on a
 * {@code workflow-sdk-} thread, not on this one. The offset is acknowledged
 * after the result publish returns. A publish failure propagates so the task
 * is redelivered. Spring singleton; the decider map is immutable.
 */
@Component
@Slf4j
public class WorkflowTaskListener {

    private final Map<String, WorkflowDecider> byType;
    private final KafkaTemplate<String, WorkflowTaskCompletion> kafka;
    private final String resultsTopic;

    /**
     * Indexes the deciders and wires the result producer.
     *
     * @param deciders every decider bean; workflow types must be unique
     * @param kafka result producer; the value is the {@link WorkflowTaskCompletion} record
     * @param resultsTopic {@code workflow.task.results}
     * @throws IllegalStateException if two deciders share a workflow type
     */
    public WorkflowTaskListener(
            List<WorkflowDecider> deciders,
            KafkaTemplate<String, WorkflowTaskCompletion> kafka,
            @Value("${workflow.dispatch.workflow-task-results-topic:workflow.task.results}") String resultsTopic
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
     * Handles one workflow task.
     *
     * @param task deserialized task; not null when Spring Kafka invokes this method
     */
    @KafkaListener(
            topics = "${workflow.dispatch.workflow-tasks-topic:workflow.tasks}",
            groupId = "${workflow.worker.workflow-task-consumer-group:workflow-worker-workflow-tasks}"
    )
    public void onWorkflowTask(WorkflowTask task) {
        WorkflowTaskBlockHook.honor();
        WorkflowTaskCompletion completion = decide(task);
        publish(completion);
        log.info("workflow task decided workflowId={} type={} eventId={} attempt={} commands={} failure={}",
                task.workflowId(), task.workflowType(), task.scheduledEventId(), task.attempt(),
                completion.commands().size(), completion.failure());
    }

    /**
     * Runs the decider, converting a missing decider or an exception into a failure completion.
     *
     * @param task workflow task
     * @return completion to publish; never null
     */
    WorkflowTaskCompletion decide(WorkflowTask task) {
        WorkflowDecider decider = byType.get(task.workflowType());
        if (decider == null) {
            return failure(task, "UNKNOWN_WORKFLOW_TYPE:" + task.workflowType());
        }
        try {
            List<WorkflowCommand> commands = decider.decide(task);
            return new WorkflowTaskCompletion(
                    task.workflowId(), task.scheduledEventId(), task.attempt(), commands, null);
        } catch (RuntimeException ex) {
            String message = ex.getMessage();
            if (message != null && message.startsWith(UnsupportedWorkflowVersion.REASON)) {
                log.warn("workflow task rejected unsupported version workflowId={} type={} eventId={} attempt={}",
                        task.workflowId(), task.workflowType(), task.scheduledEventId(), task.attempt());
                return failure(task, message);
            }
            String error = "DECIDER_EXCEPTION:" + ex.getClass().getName();
            if (message != null && !message.isBlank()) {
                error = error + ":" + message;
            }
            log.warn("workflow task decision failed workflowId={} type={} eventId={} attempt={}",
                    task.workflowId(), task.workflowType(), task.scheduledEventId(), task.attempt(), ex);
            return failure(task, error);
        }
    }

    private static WorkflowTaskCompletion failure(WorkflowTask task, String error) {
        return new WorkflowTaskCompletion(task.workflowId(), task.scheduledEventId(), task.attempt(), List.of(), error);
    }

    private void publish(WorkflowTaskCompletion completion) {
        try {
            kafka.send(resultsTopic, completion.workflowId().toString(), completion).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted publishing workflow task result", ex);
        } catch (Exception ex) {
            throw new IllegalStateException(
                    "workflow task result publish failed workflowId=" + completion.workflowId(), ex);
        }
    }
}
