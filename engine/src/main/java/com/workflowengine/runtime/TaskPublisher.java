package com.workflowengine.runtime;

import com.workflowengine.api.activity.ActivityContext;
import com.workflowengine.api.workflow.WorkflowTask;

/**
 * Publishes tasks after the transaction that scheduled them has committed.
 *
 * <p>Two kinds of task exist since Phase 14. A <strong>workflow task</strong>
 * asks a worker to replay history and decide; an <strong>activity task</strong>
 * asks a worker to run one activity attempt. Both are transport only: the
 * history and the projection already record that the task is outstanding, so
 * a lost publish is repaired by republishing from that record.
 *
 * <p>The publisher waits for the broker acknowledgement, not for the worker.
 * Implementations must be safe to call from {@code workflow-*} threads, Kafka
 * listener threads, and the scheduler.
 */
public interface TaskPublisher {

    /**
     * Sends an activity task.
     *
     * @param task context for the current attempt; not null
     * @throws RuntimeException when the broker does not acknowledge the record
     */
    void publishActivityTask(ActivityContext task);

    /**
     * Sends a workflow task.
     *
     * @param task outstanding workflow task with its history; not null
     * @throws RuntimeException when the broker does not acknowledge the record
     */
    void publishWorkflowTask(WorkflowTask task);
}
