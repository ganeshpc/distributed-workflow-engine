package com.workflowengine.matching;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;

/**
 * Primary key of {@link ActivityRetryEntity}: one scheduled activity in one execution.
 *
 * <p>JPA {@code @IdClass}. The scheduled event id does not change when the
 * server retries the activity. Equality is the two ids. Not an entity, and
 * not a history identity. No failure handling of its own.
 */
public final class ActivityRetryKey implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Execution id. */
    private UUID workflowInstanceId;

    /** {@code ACTIVITY_SCHEDULED} event id. */
    private long scheduledEventId;

    /**
     * Required by JPA.
     */
    public ActivityRetryKey() {
    }

    /**
     * Builds a key.
     *
     * @param workflowInstanceId execution id; not null
     * @param scheduledEventId {@code ACTIVITY_SCHEDULED} event id
     */
    public ActivityRetryKey(UUID workflowInstanceId, long scheduledEventId) {
        this.workflowInstanceId = workflowInstanceId;
        this.scheduledEventId = scheduledEventId;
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
     * Scheduling event id.
     *
     * @return the {@code ACTIVITY_SCHEDULED} id
     */
    public long getScheduledEventId() {
        return scheduledEventId;
    }

    /** {@inheritDoc} */
    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof ActivityRetryKey key)) {
            return false;
        }
        return scheduledEventId == key.scheduledEventId && Objects.equals(workflowInstanceId, key.workflowInstanceId);
    }

    /** {@inheritDoc} */
    @Override
    public int hashCode() {
        return Objects.hash(workflowInstanceId, scheduledEventId);
    }
}
