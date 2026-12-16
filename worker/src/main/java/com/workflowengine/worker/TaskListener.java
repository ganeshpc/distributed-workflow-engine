package com.workflowengine.worker;

import com.workflowengine.api.activity.ActivityCompletion;
import com.workflowengine.api.activity.ActivityContext;
import com.workflowengine.api.activity.ActivityHeartbeats;
import com.workflowengine.api.activity.ActivityResult;
import com.workflowengine.api.activity.ActivityTask;
import com.workflowengine.worker.idempotency.ActivityIdempotencyStore;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * Consumes one activity task and publishes the result for that attempt.
 *
 * <p>Phase 6: if {@link ActivityIdempotencyStore} already has
 * {@code (workflowId, stepName, attempt)}, this listener publishes that stored
 * result and does not call the activity. Otherwise it executes, commits the
 * completion, then publishes the committed row. The offset is acknowledged
 * only after this method returns, so a crash before the commit redelivers and
 * may execute again. A crash after the commit republishes without executing.
 *
 * <p>Since Phase 15 the Kafka value is an {@link ActivityTask} on
 * {@code activity.tasks.<queue>}. The completion echoes its token. Spring
 * Kafka passes that record in. A value that is not that record is logged and
 * skipped by the consumer error handler. The consumer group is
 * {@code workflow-worker-tasks}. Activity failure is a normal result message.
 * The token is not logged. Runs on the Kafka listener thread. One process,
 * concurrency 1 by default.
 */
@Component
@Slf4j
public class TaskListener {

    private final WorkerActivityInvoker invoker;
    private final ActivityIdempotencyStore completions;
    private final KafkaTemplate<String, ActivityCompletion> kafka;
    private final ActivityHeartbeatClient heartbeats;
    private final String resultsTopic;

    /**
     * Wires the invoker, the attempt store, and the result producer.
     *
     * @param invoker local activity lookup; not called when the attempt is already stored
     * @param completions worker record of finished attempts
     * @param kafka result producer; the value is the {@link ActivityCompletion} record
     * @param heartbeats sends progress to the engine while {@code execute} runs
     * @param resultsTopic {@code activity.results}
     */
    public TaskListener(
            WorkerActivityInvoker invoker,
            ActivityIdempotencyStore completions,
            KafkaTemplate<String, ActivityCompletion> kafka,
            ActivityHeartbeatClient heartbeats,
            @Value("${workflow.dispatch.results-topic:activity.results}") String resultsTopic
    ) {
        this.invoker = invoker;
        this.completions = completions;
        this.kafka = kafka;
        this.heartbeats = heartbeats;
        this.resultsTopic = resultsTopic;
    }

    /**
     * Handles one task record.
     *
     * @param task deserialized task; not null when Spring Kafka invokes this method
     * @param topic Kafka topic the record arrived on; the activity queue's delivery target
     */
    @KafkaListener(
            topics = "#{@workerTaskQueues.activityTopics()}",
            groupId = "${workflow.worker.consumer-group:workflow-worker-tasks}"
    )
    public void onTask(ActivityTask task, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        ActivityTaskDelivery.observe(topic, task);
        ActivityContext context = task.context();
        ActivityCompletion stored = completions
                .find(context.workflowId(), context.stepName(), context.attempt())
                .orElse(null);
        if (stored != null) {
            publish(context, stored);
            log.info("result republished workflowId={} type={} step={} attempt={} queue={} success={}",
                    context.workflowId(), context.workflowType(), context.stepName(), context.attempt(),
                    task.taskQueue(), stored.success());
            return;
        }
        ActivityHeartbeats.bind(details -> heartbeats.beat(task.taskToken(), details));
        ActivityResult result;
        try {
            result = invoker.invoke(context);
        } finally {
            ActivityHeartbeats.clear();
        }
        ActivityCompletion completion = completions.record(context, result, task.taskToken());
        publish(context, completion);
        log.info("result published workflowId={} type={} step={} attempt={} queue={} success={}",
                context.workflowId(), context.workflowType(), context.stepName(), context.attempt(),
                task.taskQueue(), completion.success());
    }

    private void publish(ActivityContext task, ActivityCompletion completion) {
        try {
            kafka.send(resultsTopic, task.workflowId().toString(), completion)
                    .get(10, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted publishing result", ex);
        } catch (Exception ex) {
            throw new IllegalStateException("result publish failed workflowId=" + task.workflowId(), ex);
        }
    }
}
