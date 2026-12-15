package com.workflowengine.worker.workflow;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Test seam that chooses which ORDER function the decider replays.
 *
 * <p>The deployed function is {@link OrderWorkflowImpl}. It does not call
 * {@code Workflow.getVersion}, so an execution started on that code keeps the
 * Phase 16 command list and the documented terminal versions. A test deploys
 * {@link VersionedOrderWorkflow} or {@link NarrowOrderWorkflow} to prove a
 * later binary can replay that history. The decider reads this hook on the
 * Kafka listener thread, before replay starts. The workflow thread does not
 * read it, and the version number still comes only from history or from the
 * code's maximum.
 *
 * <p>JVM-static, like {@link WorkflowCodeHook}. Tests that deploy a function
 * must {@link #clear()} in {@code finally} and in {@code @AfterEach}. Production
 * leaves the reference at {@link OrderWorkflowImpl}.
 */
public final class OrderChange {

    /**
     * Change id used by the versioned ORDER functions. Stored as
     * {@code workflow_event.step_name} when a marker is recorded.
     */
    public static final String CHANGE_ID = "order-notify-before-ship";

    private static final AtomicReference<Class<?>> IMPLEMENTATION =
            new AtomicReference<>(OrderWorkflowImpl.class);

    private OrderChange() {
    }

    /**
     * Deploys {@code implementation} for the next workflow tasks in this JVM.
     *
     * @param implementation workflow class with a no-arg constructor and one
     * {@link com.workflowengine.sdk.WorkflowMethod}; not null
     */
    public static void deploy(Class<?> implementation) {
        IMPLEMENTATION.set(implementation);
    }

    /**
     * The class {@link OrderWorkflowDecider} replays.
     *
     * @return the deployed class; never null
     */
    public static Class<?> implementation() {
        return IMPLEMENTATION.get();
    }

    /**
     * Deploys {@link OrderWorkflowImpl} again. Safe when nothing was deployed.
     */
    public static void clear() {
        IMPLEMENTATION.set(OrderWorkflowImpl.class);
    }
}
