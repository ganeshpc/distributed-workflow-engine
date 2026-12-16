package com.workflowengine.timer;

import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Reads and deletes durable timer rows.
 *
 * <p>The due query is bounded by {@link Limit} so one poller pass cannot load
 * the whole table. Firing deletes the row inside the caller's transaction.
 * Spring Data singleton. No business rules.
 */
public interface WorkflowTimerRepository extends JpaRepository<WorkflowTimerEntity, WorkflowTimerKey> {

    /**
     * Timers whose fire time is due, oldest first, at most {@code limit} rows.
     *
     * @param fireAt engine clock instant; timers at or before this instant are due
     * @param limit maximum rows; not null
     * @return due timers; never null
     */
    List<WorkflowTimerEntity> findByFireAtLessThanEqualOrderByFireAtAsc(Instant fireAt, Limit limit);

    /**
     * Loads one timer.
     *
     * @param workflowInstanceId execution id
     * @param startedEventId {@code TIMER_STARTED} event id
     * @return the row, or empty when it already fired
     */
    Optional<WorkflowTimerEntity> findByWorkflowInstanceIdAndStartedEventId(
            UUID workflowInstanceId,
            long startedEventId
    );

    /**
     * Every unfired timer on one run.
     *
     * <p>Continue-as-new deletes these without appending {@code TIMER_FIRED}.
     * The new run does not inherit them. Terminate deletes them the same way.
     *
     * @param workflowInstanceId execution id
     * @return unfired timers; never null
     */
    List<WorkflowTimerEntity> findByWorkflowInstanceId(UUID workflowInstanceId);

    /**
     * Deletes every timer for one execution.
     *
     * <p>Phase 23 terminate. A timer that is already gone is a no-op. Must run
     * in the caller's transaction so the delete commits with {@code WORKFLOW_TERMINATED}.
     * Continue-as-new uses {@link #findByWorkflowInstanceId} and deletes that list.
     *
     * @param workflowInstanceId execution id
     */
    void deleteByWorkflowInstanceId(UUID workflowInstanceId);
}
