package com.workflowengine.worker.workflow;

import com.workflowengine.sdk.ActivityOptions;
import com.workflowengine.sdk.NonDeterministicWorkflowException;
import com.workflowengine.sdk.Workflow;
import com.workflowengine.sdk.WorkflowReplayer;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowCommandType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Replays a recorded ORDER history through the workflow function.
 *
 * <p>The resource is a closed happy path in engine event order. The function
 * must reproduce its commands, and a function that schedules a different
 * activity first must fail with non-determinism.
 */
class OrderWorkflowReplayTest {

    private static final String RESOURCE = "replay/order-completed.json";
    private static final long TIMEOUT = OrderWorkflow.ACTIVITY_TIMEOUT.toMillis();
    private static final String LAST = "{\"stub\":true,\"activity\":\"SEND_NOTIFICATION\"}";

    /** The recorded history replays to exactly those commands. */
    @Test
    void recordedHistoryReproducesTheCommands() throws Exception {
        List<WorkflowCommand> commands = WorkflowReplayer.replayResource(OrderWorkflowImpl.class, RESOURCE);

        assertThat(commands).containsExactly(
                WorkflowCommand.scheduleActivity("CREATE_ORDER", TIMEOUT),
                WorkflowCommand.scheduleActivity("RESERVE_INVENTORY", TIMEOUT),
                WorkflowCommand.scheduleActivity("PROCESS_PAYMENT", TIMEOUT),
                WorkflowCommand.scheduleActivity("CREATE_SHIPMENT", TIMEOUT),
                WorkflowCommand.scheduleActivity("SEND_NOTIFICATION", TIMEOUT),
                WorkflowCommand.completeWorkflow(LAST));
        assertThat(commands).allSatisfy(command -> assertThat(command).isNotNull());
        assertThat(commands.getLast().type()).isEqualTo(WorkflowCommandType.COMPLETE_WORKFLOW);
        String bytecode = new String(OrderWorkflowImpl.class.getResourceAsStream("OrderWorkflowImpl.class").readAllBytes(),
                StandardCharsets.ISO_8859_1);
        assertThat(bytecode)
                .doesNotContain("currentTimeMillis")
                .doesNotContain("nanoTime")
                .doesNotContain("randomUUID")
                .doesNotContain("java/util/Random")
                .doesNotContain("java/time/Instant");
    }

    /** Swapping the first two activities disagrees with the recorded history. */
    @Test
    void swappedActivityOrderIsNonDeterministic() {
        assertThatThrownBy(() -> WorkflowReplayer.replayResource(SwappedOrderWorkflow.class, RESOURCE))
                .isInstanceOf(NonDeterministicWorkflowException.class)
                .hasMessageContaining("NON_DETERMINISTIC")
                .hasMessageContaining("RESERVE_INVENTORY")
                .hasMessageContaining("CREATE_ORDER");
    }

    /**
     * ORDER with the first two activities exchanged. Used only to prove replay
     * rejects a different command sequence.
     */
    public static final class SwappedOrderWorkflow implements OrderWorkflow {

        private final OrderActivities activities = Workflow.newActivityStub(
                OrderActivities.class, ActivityOptions.startToClose(ACTIVITY_TIMEOUT));

        /** Schedules reserve before create. */
        @Override
        public String execute(String workflowInputJson) {
            activities.reserveInventory();
            String created = activities.createOrder();
            activities.processPayment();
            activities.createShipment();
            activities.sendNotification();
            return created;
        }
    }
}
