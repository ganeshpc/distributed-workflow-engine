package com.workflowengine.matching;

/**
 * Where the next publish of a workflow-task attempt should go.
 *
 * <p>{@link #PENDING} means the attempt has been scheduled and not yet routed.
 * The first publish either keeps it on the normal queue ({@link #NORMAL}) or
 * sends it to the sticky queue ({@link #STICKY}) and stamps a schedule-to-start
 * deadline. When that deadline passes, the row returns to {@link #NORMAL} and
 * the next publish carries the full history. Activity attempts are always
 * {@link #NORMAL}. Stored as the enum name. Changing it does not append history
 * and does not change {@code workflow_instance.version}.
 */
public enum TaskRouting {

    /** Scheduled, not yet routed to a queue. */
    PENDING,

    /** Delivered, or about to be delivered, on the worker's sticky queue. */
    STICKY,

    /** Delivered, or about to be delivered, on the execution's normal queue. */
    NORMAL
}
