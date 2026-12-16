package com.workflowengine.runtime;

import com.workflowengine.api.activity.ActivityTask;
import com.workflowengine.api.matching.TaskQueueNames;
import com.workflowengine.api.workflow.QueryTask;
import com.workflowengine.api.workflow.WorkflowTask;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Persist-then-publish sender. One Kafka topic per task queue.
 *
 * <p>There is no outbox row. The scheduling transaction commits first; this
 * class publishes afterward. The topic is {@code <prefix><queue>} from
 * {@link TaskQueueNames#topic}: workflow tasks use
 * {@code workflow.tasks.<queue>} and activity tasks use
 * {@code activity.tasks.<queue>} unless a test overrides the prefix. A sticky
 * workflow task uses the worker's sticky queue as that suffix.
 * {@link java.util.concurrent.Future#get} waits for the Kafka acknowledgement
 * only. A lost task is republished by the recovery scanner from the matching
 * row, on the queue that row names, with the same token. Records are keyed by
 * workflow id so one execution's tasks stay in one partition. The token is
 * not logged.
 *
 * <p>Spring singleton. Called from executor, listener, and scheduler threads.
 */
@Component
public class KafkaTaskPublisher implements TaskPublisher {

    private final KafkaTemplate<String, Object> kafka;
    private final String activityTopicPrefix;
    private final String workflowTopicPrefix;
    private final String queryTopicPrefix;

    /**
     * Builds the publisher.
     *
     * @param kafka producer; values are {@code engine-api} records written as JSON by Spring Kafka
     * @param activityTopicPrefix prefix for activity queues, default {@code activity.tasks.}
     * @param workflowTopicPrefix prefix for workflow queues, default {@code workflow.tasks.}
     * @param queryTopicPrefix prefix for query queues, default {@code workflow.queries.}
     */
    public KafkaTaskPublisher(
            KafkaTemplate<String, Object> kafka,
            @Value("${workflow.dispatch.activity-task-topic-prefix:activity.tasks.}") String activityTopicPrefix,
            @Value("${workflow.dispatch.workflow-task-topic-prefix:workflow.tasks.}") String workflowTopicPrefix,
            @Value("${workflow.dispatch.query-topic-prefix:workflow.queries.}") String queryTopicPrefix
    ) {
        this.kafka = kafka;
        this.activityTopicPrefix = activityTopicPrefix;
        this.workflowTopicPrefix = workflowTopicPrefix;
        this.queryTopicPrefix = queryTopicPrefix;
    }

    /** {@inheritDoc} */
    @Override
    public void publishActivityTask(ActivityTask task) {
        send(TaskQueueNames.topic(activityTopicPrefix, task.taskQueue()), task.context().workflowId(), task,
                "activity task queue=" + task.taskQueue() + " step=" + task.context().stepName());
    }

    /** {@inheritDoc} */
    @Override
    public void publishQuery(QueryTask task) {
        send(TaskQueueNames.topic(queryTopicPrefix, task.taskQueue()), task.workflowId(), task,
                "query queue=" + task.taskQueue() + " name=" + task.queryName());
    }

    /** {@inheritDoc} */
    @Override
    public void publishWorkflowTask(WorkflowTask task) {
        send(TaskQueueNames.topic(workflowTopicPrefix, task.taskQueue()), task.workflowId(), task,
                "workflow task queue=" + task.taskQueue() + " eventId=" + task.scheduledEventId());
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
