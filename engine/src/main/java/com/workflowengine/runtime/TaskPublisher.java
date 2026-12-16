package com.workflowengine.runtime;

import com.workflowengine.api.activity.ActivityHeartbeatResponse;
import com.workflowengine.api.activity.ActivityTask;
import com.workflowengine.api.workflow.QueryTask;
import com.workflowengine.api.workflow.WorkflowTask;

/**
 * Publishes tasks after the transaction that scheduled them has committed.
 *
 * <p>Two kinds of task exist since Phase 14. A <strong>workflow task</strong>
 * asks a worker to replay history and decide; an <strong>activity task</strong>
 * asks a worker to run one activity attempt. Since Phase 15 each kind is
 * delivered on the Kafka topic for its task queue. The broker is transport
 * only: the history, the projection, and the task token already record that
 * the task is outstanding, so a lost publish is repaired by republishing the
 * same token from that record.
 *
 * <p>The publisher waits for the broker acknowledgement, not for the worker.
 * Implementations must be safe to call from {@code workflow-*} threads, Kafka
 * listener threads, and the scheduler. They must not log the task token.
 */
public interface TaskPublisher {

    /**
     * Sends an activity task to its queue's topic.
     *
     * @param task token, queue, and context for the current attempt; not null
     * @throws RuntimeException when the broker does not acknowledge the record
     */
    void publishActivityTask(ActivityTask task);

    /**
     * Sends a workflow task to its queue's topic.
     *
     * @param task outstanding workflow task, including its token and queue; not null
     * @throws RuntimeException when the broker does not acknowledge the record
     */
    void publishWorkflowTask(WorkflowTask task);

    /**
     * Sends a query task to {@code workflow.queries.<queue>}.
     *
     * <p>The query does not append history. A lost request times out at the
     * HTTP caller; it is not recovered by the scanner.
     *
     * @param task full history and the query name; not null
     * @throws RuntimeException when the broker does not acknowledge the record
     */
    void publishQuery(QueryTask task);

    /**
     * Sends a heartbeat reply on {@code activity.heartbeat.results}.
     *
     * <p>The record is keyed by the activity task token. The token is not logged.
     * A lost reply makes the activity's wait time out; the heartbeat itself
     * is already stored. Nothing is appended.
     *
     * @param taskToken activity task token; not logged
     * @param response reply correlated by its reply token; not null
     * @throws RuntimeException when the broker does not acknowledge the record
     */
    void publishHeartbeatResponse(String taskToken, ActivityHeartbeatResponse response);
}
