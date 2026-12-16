package com.workflowengine.runtime;

import com.workflowengine.api.activity.ActivityContext;
import com.workflowengine.api.workflow.WorkflowTask;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Persist-then-publish sender for {@code activity.tasks} and {@code workflow.tasks}.
 *
 * <p>There is no outbox row. The scheduling transaction commits first; this
 * class publishes afterward. {@link java.util.concurrent.Future#get} waits for
 * the Kafka acknowledgement only. A lost activity task is republished by the
 * recovery scanner from the {@code RUNNING} row. A lost workflow task is
 * republished by the scanner from history and, failing that, times out and is
 * rescheduled. Both topics are keyed by workflow id so one execution's tasks
 * stay in one partition.
 *
 * <p>Spring singleton. Called from executor, listener, and scheduler threads.
 */
@Component
public class KafkaTaskPublisher implements TaskPublisher {

    private final KafkaTemplate<String, Object> kafka;
    private final String activityTasksTopic;
    private final String workflowTasksTopic;

    /**
     * Builds the publisher.
     *
     * @param kafka producer; values are {@code engine-api} records written as JSON by Spring Kafka
     * @param activityTasksTopic activity task topic, default {@code activity.tasks}
     * @param workflowTasksTopic workflow task topic, default {@code workflow.tasks}
     */
    public KafkaTaskPublisher(
            KafkaTemplate<String, Object> kafka,
            @Value("${workflow.dispatch.tasks-topic:activity.tasks}") String activityTasksTopic,
            @Value("${workflow.dispatch.workflow-tasks-topic:workflow.tasks}") String workflowTasksTopic
    ) {
        this.kafka = kafka;
        this.activityTasksTopic = activityTasksTopic;
        this.workflowTasksTopic = workflowTasksTopic;
    }

    /** {@inheritDoc} */
    @Override
    public void publishActivityTask(ActivityContext task) {
        send(activityTasksTopic, task.workflowId(), task, "activity task step=" + task.stepName());
    }

    /** {@inheritDoc} */
    @Override
    public void publishWorkflowTask(WorkflowTask task) {
        send(workflowTasksTopic, task.workflowId(), task, "workflow task eventId=" + task.scheduledEventId());
    }

    /**
     * Sends one record and waits up to 10 seconds for the broker ack.
     *
     * @param topic destination topic
     * @param workflowId record key
     * @param value record value
     * @param what description for the failure message
     * @throws IllegalStateException when the send fails or is interrupted
     */
    private void send(String topic, UUID workflowId, Object value, String what) {
        try {
            kafka.send(topic, workflowId.toString(), value).get(10, TimeUnit.SECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted publishing " + what, ex);
        } catch (RuntimeException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new IllegalStateException("publish failed workflowId=" + workflowId + " " + what, ex);
        }
    }
}
