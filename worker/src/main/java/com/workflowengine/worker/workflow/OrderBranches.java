package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.ActivityFailure;
import com.workflowengine.sdk.WorkflowFailure;

import java.util.ArrayList;
import java.util.List;

/**
 * ORDER activity sequence shared by the Phase 18 demonstration functions.
 *
 * <p>{@link VersionedOrderWorkflow} chooses {@code notifyBeforeShip} from
 * {@code Workflow.getVersion}. {@link NarrowOrderWorkflow} keeps the original
 * order after its version check. {@link OrderWorkflowImpl} does not use this
 * class, so the deployed saga stays the Phase 16 function. The method runs on
 * the workflow thread and does no I/O. An {@link ActivityFailure} compensates
 * completed activities newest first and then fails the workflow.
 */
final class OrderBranches {

    private OrderBranches() {
    }

    /**
     * Runs the five ORDER activities and returns the last output.
     *
     * @param activities stub created by the workflow function; not null
     * @param notifyBeforeShip true to send the notification before creating the
     * shipment; false keeps shipment then notification
     * @return the last activity's output JSON
     */
    static String run(OrderActivities activities, boolean notifyBeforeShip) {
        List<String> completed = new ArrayList<>();
        try {
            String last = activities.createOrder();
            completed.add("CREATE_ORDER");
            last = activities.reserveInventory();
            completed.add("RESERVE_INVENTORY");
            last = activities.processPayment();
            completed.add("PROCESS_PAYMENT");
            if (notifyBeforeShip) {
                last = activities.sendNotification();
                completed.add("SEND_NOTIFICATION");
                last = activities.createShipment();
                completed.add("CREATE_SHIPMENT");
            } else {
                last = activities.createShipment();
                completed.add("CREATE_SHIPMENT");
                last = activities.sendNotification();
                completed.add("SEND_NOTIFICATION");
            }
            return last;
        } catch (ActivityFailure failure) {
            compensate(activities, completed);
            throw new WorkflowFailure(failure.getError());
        }
    }

    /**
     * Undoes {@code completed} from newest to oldest.
     *
     * @param activities stub that schedules the compensation activities
     * @param completed forward activities that succeeded, oldest first
     */
    private static void compensate(OrderActivities activities, List<String> completed) {
        for (int i = completed.size() - 1; i >= 0; i--) {
            try {
                compensateOne(activities, completed.get(i));
            } catch (ActivityFailure failure) {
                throw new WorkflowFailure(failure.getError());
            }
        }
    }

    /**
     * Schedules the compensation activity for one forward activity.
     *
     * @param activities stub
     * @param forwardActivity a completed forward activity name
     */
    private static void compensateOne(OrderActivities activities, String forwardActivity) {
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
