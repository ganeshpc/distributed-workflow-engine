package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.ActivityInterface;
import com.workflowengine.sdk.ActivityMethod;

/**
 * Activity stubs the ORDER workflow function calls.
 *
 * <p>These methods are not the worker's {@code Activity} beans. Calling one
 * during replay schedules that activity name and parks until history has its
 * result. The beans in {@code com.workflowengine.worker.activity} still execute
 * the stub body when the engine publishes the activity task. Names match the
 * projection rows {@code OrderWorkflowDefinition} lays out.
 *
 * <p>Each method returns the activity's output JSON, or throws
 * {@code ActivityFailure} when history recorded a failure or a timeout.
 * Arguments are omitted on purpose: step input stays null, and every activity
 * sees the workflow input from the task.
 */
@ActivityInterface
public interface OrderActivities {

    /**
     * Schedules {@code CREATE_ORDER}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "CREATE_ORDER")
    String createOrder();

    /**
     * Schedules {@code RESERVE_INVENTORY}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "RESERVE_INVENTORY")
    String reserveInventory();

    /**
     * Schedules {@code PROCESS_PAYMENT}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "PROCESS_PAYMENT")
    String processPayment();

    /**
     * Schedules {@code CREATE_SHIPMENT}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "CREATE_SHIPMENT")
    String createShipment();

    /**
     * Schedules {@code SEND_NOTIFICATION}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "SEND_NOTIFICATION")
    String sendNotification();

    /**
     * Schedules {@code COMPENSATE_CREATE_ORDER}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "COMPENSATE_CREATE_ORDER")
    String compensateCreateOrder();

    /**
     * Schedules {@code COMPENSATE_RESERVE_INVENTORY}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "COMPENSATE_RESERVE_INVENTORY")
    String compensateReserveInventory();

    /**
     * Schedules {@code COMPENSATE_PROCESS_PAYMENT}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "COMPENSATE_PROCESS_PAYMENT")
    String compensateProcessPayment();

    /**
     * Schedules {@code COMPENSATE_CREATE_SHIPMENT}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "COMPENSATE_CREATE_SHIPMENT")
    String compensateCreateShipment();

    /**
     * Schedules {@code COMPENSATE_SEND_NOTIFICATION}.
     *
     * @return the recorded output JSON, or null when the activity sent none
     */
    @ActivityMethod(name = "COMPENSATE_SEND_NOTIFICATION")
    String compensateSendNotification();
}
