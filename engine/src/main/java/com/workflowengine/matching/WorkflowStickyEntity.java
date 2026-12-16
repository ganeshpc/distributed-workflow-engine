package com.workflowengine.matching;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.UUID;

/**
 * Sticky assignment for one execution: which worker queue receives the next
 * workflow task, and the last history event that worker has cached.
 *
 * <p>Phase 15 matching row, not a history event. Written when a worker
 * completes a workflow task and names its sticky queue. The next publish of a
 * workflow task for this execution goes to {@code stickyQueue} and carries only
 * events with {@code event_id} greater than {@code seenEventId}. If that
 * delivery's schedule-to-start deadline passes, or the worker reports a cache
 * miss, the row is deleted and the attempt is published on the normal queue
 * with the full history. Deleting or replacing this row does not change
 * {@code workflow_instance.version}.
 *
 * <p>One row per execution. Not thread-safe. Mutated inside the caller's
 * transaction. Lombok generates the accessors and the JPA constructor.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "workflow_sticky")
public class WorkflowStickyEntity {

    /** Execution this assignment belongs to. Primary key. */
    @Id
    @Column(name = "workflow_instance_id", nullable = false)
    private UUID workflowInstanceId;

    /** Workflow task queue only this worker subscribes to. */
    @Column(name = "sticky_queue", nullable = false, length = 128)
    private String stickyQueue;

    /**
     * Last history event id the worker cached. The next sticky task carries
     * events after this id, through the new scheduling event.
     */
    @Column(name = "seen_event_id", nullable = false)
    private long seenEventId;

    /**
     * How long, in milliseconds, a sticky delivery may wait before the engine
     * falls back to the normal queue. Copied from engine configuration when
     * the assignment is written. Zero means the next poll treats it as due.
     */
    @Column(name = "schedule_to_start_ms", nullable = false)
    private long scheduleToStartMs;
}
