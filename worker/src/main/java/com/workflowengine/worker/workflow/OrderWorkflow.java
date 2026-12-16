package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.WorkflowInterface;
import com.workflowengine.sdk.WorkflowMethod;

import java.time.Duration;

/**
 * ORDER workflow contract: one function the SDK replays from history.
 *
 * <p>Phase 16 replaces the hand-written decider loop with this method.
 * {@link OrderWorkflowImpl} is the function. The engine still admits the type
 * from {@code OrderWorkflowDefinition}; this interface is only the worker-side
 * code. {@link #ACTIVITY_TIMEOUT} is the start-to-close timeout on every
 * activity the function schedules, including compensations.
 *
 * <p>The method runs on a workflow-sdk thread. It must stay deterministic.
 * There is no failure handling on the interface itself.
 */
@WorkflowInterface
public interface OrderWorkflow {

    /** Start-to-close timeout on every ORDER activity command. Five minutes. */
    Duration ACTIVITY_TIMEOUT = Duration.ofMinutes(5);

    /**
     * Runs the ORDER saga for one execution.
     *
     * @param workflowInputJson workflow input JSON supplied on every replay; not null.
     * The activity stubs do not receive it as an argument. The worker activities
     * read the same JSON from the activity task.
     * @return the last successful activity's output JSON, which becomes the
     * workflow result
     */
    @WorkflowMethod
    String execute(String workflowInputJson);
}
