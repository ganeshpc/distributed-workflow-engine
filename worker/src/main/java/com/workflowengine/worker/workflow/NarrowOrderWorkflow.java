package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.ActivityOptions;
import com.workflowengine.sdk.Workflow;

/**
 * ORDER binary whose supported range no longer includes version 1.
 *
 * <p>Not the deployed function. A test deploys it through {@link OrderChange}
 * against history that recorded version 1 of {@link OrderChange#CHANGE_ID}.
 * {@link Workflow#getVersion} then fails the workflow task with
 * {@code UNSUPPORTED_VERSION}. The execution stays open. If a history recorded
 * version 2, the call would return 2 and the original activity order would run.
 * This class does not read a clock. {@link OrderWorkflowImpl} remains the
 * function production replays.
 */
public final class NarrowOrderWorkflow implements OrderWorkflow {

    private final OrderActivities activities = Workflow.newActivityStub(
            OrderActivities.class, ActivityOptions.startToClose(ACTIVITY_TIMEOUT));

    /**
     * {@inheritDoc}
     *
     * <p>Accepts only version 2. A recorded version 1, or history with no
     * marker, is outside that range.
     */
    @Override
    public String execute(String workflowInputJson) {
        Workflow.getVersion(OrderChange.CHANGE_ID, 2, 2);
        return OrderBranches.run(activities, false);
    }
}
