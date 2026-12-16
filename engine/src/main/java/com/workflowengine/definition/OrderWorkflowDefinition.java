package com.workflowengine.definition;

import com.workflowengine.api.matching.TaskQueueNames;
import com.workflowengine.domain.StepDefinition;
import com.workflowengine.domain.WorkflowDefinition;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Engine registration of the {@code ORDER} type: create order, reserve
 * inventory, pay, ship, notify, each with a compensation activity.
 *
 * <p>Version is 1. Since Phase 14 the saga's decisions (run the five activities
 * in order; after a failure, compensate the completed ones newest first) are
 * made by the worker's {@code OrderWorkflowDecider}, which replays history.
 * This class only lays out the five {@code PENDING} projection rows at admission
 * and tells the projection which activities are compensations. The activity
 * timeout is on each schedule-activity command. Workflow tasks start on
 * {@code order-workflows}; activities are scheduled on {@code order-activities}.
 *
 * <p>Immutable Spring singleton. No failure handling of its own.
 */
@Component
public final class OrderWorkflowDefinition implements WorkflowDefinition {

    /** Client {@code type} value for this workflow. */
    public static final String TYPE = "ORDER";

    /** {@inheritDoc} */
    @Override
    public String type() {
        return TYPE;
    }

    /** {@inheritDoc} */
    @Override
    public int version() {
        return 1;
    }

    /** {@inheritDoc} */
    @Override
    public String workflowTaskQueue() {
        return TaskQueueNames.ORDER_WORKFLOWS;
    }

    /** {@inheritDoc} */
    @Override
    public String activityTaskQueue() {
        return TaskQueueNames.ORDER_ACTIVITIES;
    }

    /** {@inheritDoc} */
    @Override
    public List<StepDefinition> steps() {
        return List.of(
                new StepDefinition("CREATE_ORDER", "COMPENSATE_CREATE_ORDER"),
                new StepDefinition("RESERVE_INVENTORY", "COMPENSATE_RESERVE_INVENTORY"),
                new StepDefinition("PROCESS_PAYMENT", "COMPENSATE_PROCESS_PAYMENT"),
                new StepDefinition("CREATE_SHIPMENT", "COMPENSATE_CREATE_SHIPMENT"),
                new StepDefinition("SEND_NOTIFICATION", "COMPENSATE_SEND_NOTIFICATION")
        );
    }
}
