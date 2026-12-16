package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.ActivityFailure;
import com.workflowengine.sdk.ActivityOptions;
import com.workflowengine.sdk.CanceledFailure;
import com.workflowengine.sdk.Workflow;
import com.workflowengine.sdk.WorkflowFailure;

import java.util.ArrayList;
import java.util.List;

/**
 * ORDER saga as a workflow function.
 *
 * <p>Read top to bottom, the execution creates an order, reserves inventory,
 * takes payment, ships, and notifies. Each call is an activity stub with
 * {@link OrderWorkflow#ACTIVITY_TIMEOUT}. When every call succeeds, the
 * function returns the last output and the SDK completes the workflow with
 * it. When one fails or times out, the function compensates the activities
 * that did succeed, newest first, and then fails the workflow with the
 * original error. A compensation failure fails the workflow with that
 * compensation's error instead. The failed forward activity is not
 * compensated. With nothing completed, the function fails immediately.
 * A {@link CanceledFailure} from a later activity uses the same compensation
 * list inside {@link Workflow#runDetached} and then closes the execution as
 * {@code CANCELED}. Activities already recorded before the cancel request
 * still return their results; cancellation is observed at the next call.
 *
 * <p>The SDK constructs a new instance on a workflow-sdk thread for every
 * workflow task and replays this method from the first line. The method must
 * not read a clock, generate a random value, or do I/O. {@link WorkflowCodeHook}
 * is the test seam that throws an unexpected exception; disarmed, it does
 * nothing. An unexpected exception fails the workflow task and does not close
 * the execution. {@link ActivityFailure} is the only failure the saga catches.
 */
public final class OrderWorkflowImpl implements OrderWorkflow {

    private final OrderActivities activities = Workflow.newActivityStub(
            OrderActivities.class, ActivityOptions.startToClose(ACTIVITY_TIMEOUT));

    /**
     * {@inheritDoc}
     *
     * <p>The input JSON is not branched on. {@code failAt} is honored by the
     * activity stubs, and this function only sees the recorded result.
     */
    @Override
    public String execute(String workflowInputJson) {
        WorkflowCodeHook.throwIfArmed();
        List<String> completed = new ArrayList<>();
        try {
            String last = activities.createOrder();
            completed.add("CREATE_ORDER");
            last = activities.reserveInventory();
            completed.add("RESERVE_INVENTORY");
            last = activities.processPayment();
            completed.add("PROCESS_PAYMENT");
            last = activities.createShipment();
            completed.add("CREATE_SHIPMENT");
            last = activities.sendNotification();
            completed.add("SEND_NOTIFICATION");
            return last;
        } catch (ActivityFailure failure) {
            compensate(completed);
            throw new WorkflowFailure(failure.getError());
        } catch (CanceledFailure canceled) {
            Workflow.runDetached(() -> compensate(completed));
            throw canceled;
        }
    }

    /**
     * Undoes {@code completed} from newest to oldest.
     *
     * <p>A compensation activity that fails or times out fails the workflow
     * with that error and does not run the older compensations.
     *
     * @param completed forward activities that succeeded, oldest first
     */
    private void compensate(List<String> completed) {
        for (int i = completed.size() - 1; i >= 0; i--) {
            try {
                compensateOne(completed.get(i));
            } catch (ActivityFailure failure) {
                throw new WorkflowFailure(failure.getError());
            }
        }
    }

    /**
     * Schedules the compensation activity for one forward activity.
     *
     * @param forwardActivity a completed forward activity name
     */
    private void compensateOne(String forwardActivity) {
        switch (forwardActivity) {
            case "CREATE_ORDER" -> activities.compensateCreateOrder();
            case "RESERVE_INVENTORY" -> activities.compensateReserveInventory();
            case "PROCESS_PAYMENT" -> activities.compensateProcessPayment();
            case "CREATE_SHIPMENT" -> activities.compensateCreateShipment();
            case "SEND_NOTIFICATION" -> activities.compensateSendNotification();
            default -> throw new IllegalStateException("no compensator for " + forwardActivity);
        }
    }
}
