package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.sdk.WorkflowRuntime;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;

/**
 * Adapter from a workflow task to the ORDER workflow function.
 *
 * <p>Phase 14 made this class the saga. Phase 16 moved the saga into
 * {@link OrderWorkflowImpl}. This type only checks the definition version and
 * asks {@link WorkflowRuntime} to replay that function. The runtime runs the
 * function on a workflow-sdk thread, not on the Kafka listener thread, and
 * returns every command the function issued. {@link OrderChange} selects the
 * class on this thread before replay; production selects
 * {@link OrderWorkflowImpl}. The listener has already turned a sticky partial
 * history into the cached prefix plus the new events, including any version
 * marker in either part; this type replays that full list and does not read
 * {@link StickyHistoryCache}. A worker failure from the function is rethrown so
 * {@link WorkflowTaskListener} reports it and the engine retries the task
 * without closing the execution.
 *
 * <p>Stateless Spring singleton. Concurrent tasks are safe. The replay itself
 * rejects a clock, randomness, and I/O inside the function.
 */
@Component
public class OrderWorkflowDecider implements WorkflowDecider {

    /** Workflow type handled. */
    public static final String TYPE = "ORDER";

    /** Definition version this code replays. */
    public static final int VERSION = 1;

    /** Start-to-close timeout on every ORDER activity command. */
    public static final Duration ACTIVITY_TIMEOUT = OrderWorkflow.ACTIVITY_TIMEOUT;

    /** Forward activities in the order {@link OrderWorkflowImpl} runs them. */
    public static final List<String> FORWARD_ACTIVITIES = List.of(
            "CREATE_ORDER",
            "RESERVE_INVENTORY",
            "PROCESS_PAYMENT",
            "CREATE_SHIPMENT",
            "SEND_NOTIFICATION"
    );

    /** {@inheritDoc} */
    @Override
    public String workflowType() {
        return TYPE;
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException when {@code definitionVersion} is not {@link #VERSION}
     * @throws IllegalStateException when the workflow function fails the task
     */
    @Override
    public List<WorkflowCommand> decide(WorkflowTask task) {
        if (task.definitionVersion() != VERSION) {
            throw new IllegalArgumentException("unsupported ORDER definition version " + task.definitionVersion());
        }
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(OrderChange.implementation(), task);
        if (decision.failure() != null) {
            throw new IllegalStateException(decision.failure());
        }
        return decision.commands();
    }
}
