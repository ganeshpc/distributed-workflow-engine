package com.workflowengine.visibility;

import com.workflowengine.api.WorkflowStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

/**
 * One list-index row for an execution. Not the history, and not the projection
 * {@code GET /api/v1/workflows/{id}} reads.
 *
 * <p>{@link VisibilityIndexer} upserts this row from a {@link VisibilityTaskEntity}.
 * {@code lastEventId} moves only forward, so a redelivered or older task does
 * not regress {@code status} or {@code closeTime}. {@code startTime} is set on
 * insert and left alone after that. The row can lag the projection.
 *
 * <p>No idempotency key, input, or output. {@code taskQueue} is the Phase 15
 * queue copied from the instance. {@code parentWorkflowId} names the parent
 * run of a child and stays null for a root run. Not thread-safe; the indexer
 * writes it and the list query reads committed rows. Lombok generates the
 * accessors and the no-arg constructor.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "workflow_visibility")
public class WorkflowVisibilityEntity {

    /** Execution id. One row per execution. */
    @Id
    @Column(name = "workflow_id", nullable = false)
    private UUID workflowId;

    /** Workflow type. Searchable. Not the idempotency key. */
    @Column(name = "workflow_type", nullable = false, length = 64)
    private String workflowType;

    /** Latest applied status. May lag {@code workflow_instance.status}. */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private WorkflowStatus status;

    /** Instance {@code created_at} at the first applied task. Not updated later. */
    @Column(name = "start_time", nullable = false)
    private Instant startTime;

    /** Close time of the newest applied terminal status; null while open. */
    @Column(name = "close_time")
    private Instant closeTime;

    /** Workflow task queue, or null when the instance has none. */
    @Column(name = "task_queue", length = 255)
    private String taskQueue;

    /** Parent run of a child execution; null for a root run. */
    @Column(name = "parent_workflow_id")
    private UUID parentWorkflowId;

    /**
     * Highest applied {@code visibility_task.event_id}. An update with an
     * equal or lower id does not change this row.
     */
    @Column(name = "last_event_id", nullable = false)
    private long lastEventId;
}
