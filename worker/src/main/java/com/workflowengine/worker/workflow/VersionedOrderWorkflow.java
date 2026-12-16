package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.ActivityOptions;
import com.workflowengine.sdk.Workflow;

/**
 * ORDER with one patch: notification can run before shipment.
 *
 * <p>Not the deployed function. {@link OrderWorkflowDecider} runs
 * {@link OrderWorkflowImpl} unless a test {@link OrderChange#deploy deploys}
 * this class. {@link Workflow#getVersion} for {@link OrderChange#CHANGE_ID}
 * returns {@link Workflow#DEFAULT_VERSION} when replaying history recorded
 * before the marker, and that branch keeps shipment then notification. A new
 * execution records version 1 and sends the notification first. The version
 * comes from history or from the maximum, not from a clock.
 *
 * <p>A new instance is constructed on a workflow-sdk thread for every task.
 * {@link WorkflowCodeHook} still throws before the version check when a test
 * has armed it. An unexpected exception fails the workflow task.
 */
public final class VersionedOrderWorkflow implements OrderWorkflow {

    private final OrderActivities activities = Workflow.newActivityStub(
            OrderActivities.class, ActivityOptions.startToClose(ACTIVITY_TIMEOUT));

    /**
     * {@inheritDoc}
     *
     * <p>Version 1 notifies before it ships. {@link Workflow#DEFAULT_VERSION}
     * ships before it notifies.
     */
    @Override
    public String execute(String workflowInputJson) {
        WorkflowCodeHook.throwIfArmed();
        int version = Workflow.getVersion(OrderChange.CHANGE_ID, Workflow.DEFAULT_VERSION, 1);
        return OrderBranches.run(activities, version >= 1);
    }
}
