package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import com.workflowengine.sdk.UnsupportedWorkflowVersion;
import com.workflowengine.worker.WorkerTaskQueues;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * Consumes one workflow task, replays it through the decider for its type, and
 * publishes the commands with the task's token.
 *
 * <p>The listener subscribes to every workflow task queue this worker serves,
 * including its sticky queue when {@code consume-sticky} is on. A normal task
 * carries full history. A sticky task ({@code partialHistory}) carries only
 * the new events; {@link StickyHistoryCache} appends them to the cached
 * prefix. The decider is the SDK adapter, which replays that full list
 * (cached prefix plus the new events) from the first event. A
 * {@code MARKER_RECORDED} event is ordinary history: one that sits in the
 * cached prefix, or one that arrives in the new events, is in the list the
 * SDK replays. It does not resume a parked workflow thread. A cache miss publishes
 * {@code cacheMiss} and does not decide. The engine then sends the same
 * attempt to the normal queue with full history and appends nothing.
 *
 * <p>The decision is deterministic and has no side effects, so unlike
 * {@link com.workflowengine.worker.TaskListener} there is no completion store:
 * a redelivered or republished task is simply decided again and yields the same
 * commands, and the engine discards a completion for a task that is no longer
 * outstanding or whose token is unknown, stale, or reused. The completion echoes
 * the task token and this worker's sticky queue. The token is not logged.
 * An unknown workflow type or a decider exception is reported as a
 * failure completion ({@code UNKNOWN_WORKFLOW_TYPE:} or
 * {@code DECIDER_EXCEPTION:}). A failure whose text starts with
 * {@code UNSUPPORTED_VERSION} is forwarded unchanged so the engine records that
 * cause. Either way the engine records {@code WORKFLOW_TASK_FAILED} and retries.
 *
 * <p>Runs on the Kafka listener thread for the workflow queues this worker
 * serves, consumer group {@code workflow-worker-workflow-tasks}, separate
 * from the activity listener so a long activity does not delay decisions.
 * The listener blocks until the decider returns. The ORDER function itself
 * runs on a {@code workflow-sdk-} thread, not on this one. The offset is
 * acknowledged after the result publish returns. A publish failure propagates
 * so the task is redelivered. Spring singleton; the decider map is immutable.
 */
@Component
@Slf4j
public class WorkflowTaskListener {

    private final Map<String, WorkflowDecider> byType;
    private final KafkaTemplate<String, WorkflowTaskCompletion> kafka;
    private final StickyHistoryCache cache;
    private final WorkerTaskQueues queues;
    private final String resultsTopic;

    /**
     * Indexes the deciders and wires the result producer.
     *
     * @param deciders every decider bean; workflow types must be unique
     * @param kafka result producer; the value is the {@link WorkflowTaskCompletion} record
     * @param cache sticky history for this process
     * @param queues sticky queue named on each completion, and the subscribed topics
     * @param resultsTopic {@code workflow.task.results}
     * @throws IllegalStateException if two deciders share a workflow type
     */
    public WorkflowTaskListener(
            List<WorkflowDecider> deciders,
            KafkaTemplate<String, WorkflowTaskCompletion> kafka,
            StickyHistoryCache cache,
            WorkerTaskQueues queues,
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
        this.cache = cache;
        this.queues = queues;
        this.resultsTopic = resultsTopic;
    }

    /**
     * Handles one workflow task.
     *
     * @param task deserialized task; not null when Spring Kafka invokes this method
     * @param topic Kafka topic the record arrived on; the delivery target
     */
    @KafkaListener(
            topics = "#{@workerTaskQueues.workflowTopics()}",
            groupId = "${workflow.worker.workflow-task-consumer-group:workflow-worker-workflow-tasks}"
    )
    public void onWorkflowTask(WorkflowTask task, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        WorkflowTaskDelivery.observe(topic, task);
        WorkflowTask toDecide = prepare(task);
        if (toDecide == null) {
            return;
        }
        WorkflowTaskBlockHook.honor(task.workflowType());
        WorkflowTaskCompletion completion = decide(toDecide);
        publish(completion);
        log.info("workflow task decided workflowId={} type={} eventId={} attempt={} queue={} partial={} "
                        + "commands={} failure={}",
                task.workflowId(), task.workflowType(), task.scheduledEventId(), task.attempt(),
                task.taskQueue(), task.partialHistory(), completion.commands().size(), completion.failure());
    }

    /**
     * Resolves the history the decider should see.
     *
     * <p>Package-visible so a test can check that a sticky task's marker, whether
     * it arrived in the new events or only in the cached prefix, is in the list
     * passed to the SDK. Production calls it from {@link #onWorkflowTask}.
     *
     * @param task delivered task
     * @return the task with full history, or null when a cache miss was reported
     */
    WorkflowTask prepare(WorkflowTask task) {
        if (!task.partialHistory()) {
            cache.put(task.workflowId(), task.history());
            return task;
        }
        Optional<List<HistoryEvent>> full = cache.extend(task.workflowId(), task.history());
        if (full.isEmpty()) {
            publish(new WorkflowTaskCompletion(
                    task.workflowId(), task.scheduledEventId(), task.attempt(),
                    List.of(), null, task.taskToken(), null, true));
            log.info("sticky cache miss workflowId={} eventId={} attempt={} queue={}",
                    task.workflowId(), task.scheduledEventId(), task.attempt(), task.taskQueue());
            return null;
        }
        cache.put(task.workflowId(), full.get());
        return task.withHistory(full.get());
    }

    /**
     * Runs the decider, converting a missing decider or an exception into a failure completion.
     *
     * @param task workflow task with the history to replay
     * @return completion to publish; never null
     */
    WorkflowTaskCompletion decide(WorkflowTask task) {
        WorkflowDecider decider = byType.get(task.workflowType());
        if (decider == null) {
            return failure(task, "UNKNOWN_WORKFLOW_TYPE:" + task.workflowType());
        }
        try {
            List<WorkflowCommand> commands = decider.decide(task);
            return completion(task, commands, null);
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

    private WorkflowTaskCompletion failure(WorkflowTask task, String error) {
        return completion(task, List.of(), error);
    }

    private WorkflowTaskCompletion completion(WorkflowTask task, List<WorkflowCommand> commands, String failure) {
        return new WorkflowTaskCompletion(
                task.workflowId(), task.scheduledEventId(), task.attempt(),
                commands, failure, task.taskToken(), queues.stickyQueue(), false);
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
