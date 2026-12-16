package com.workflowengine.timer;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;

/**
 * Primary key of one durable timer: the execution and the {@code TIMER_STARTED}
 * event that created it.
 *
 * <p>JPA {@code @IdClass}. Equality is the two ids. Not an entity. No failure
 * handling of its own.
 */
public final class WorkflowTimerKey implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Execution that owns the timer. */
    private UUID workflowInstanceId;

    /** {@code TIMER_STARTED} event id. */
    private long startedEventId;

    /**
     * Required by JPA.
     */
    public WorkflowTimerKey() {
    }

    /**
     * Builds a key.
     *
     * @param workflowInstanceId execution id; not null
     * @param startedEventId {@code TIMER_STARTED} event id
     */
    public WorkflowTimerKey(UUID workflowInstanceId, long startedEventId) {
        this.workflowInstanceId = workflowInstanceId;
        this.startedEventId = startedEventId;
    }

    /**
     * Execution id.
     *
     * @return the workflow id
     */
    public UUID getWorkflowInstanceId() {
        return workflowInstanceId;
    }

    /**
     * Started-event id.
     *
     * @return the event id
     */
    public long getStartedEventId() {
        return startedEventId;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof WorkflowTimerKey key)) {
            return false;
        }
        return startedEventId == key.startedEventId && Objects.equals(workflowInstanceId, key.workflowInstanceId);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(workflowInstanceId, startedEventId);
    }
}
