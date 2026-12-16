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
 * One queued visibility update, written in the append transaction and deleted
 * by {@link VisibilityIndexer} after the upsert commits.
 *
 * <p>This is not a history event and not a projection row. Identity is a
 * client-generated UUID so inserting it does not force an early flush of the
 * dirty {@code workflow_instance} (that would bump {@code @Version} more than
 * once per append transaction). There is no high-water mark on {@code id}:
 * the indexer selects rows that are due, not "every id below N".
 *
 * <p>{@code notBefore} is {@link Instant#EPOCH} when the task is first due.
 * After a failed apply the indexer pushes it forward so the same row does not
 * consume the whole pass. Not thread-safe; one persistence context.
 *
 * <p>No idempotency key and no input or output payload. {@code taskQueue} is
 * copied from the instance. {@code parentWorkflowId} is set when the run is a
 * child. Lombok generates the accessors and the no-arg constructor.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "visibility_task")
public class VisibilityTaskEntity {

    /** Primary key assigned in the engine, not by the database. */
    @Id
    @Column(name = "id", nullable = false)
    private UUID id;

    /** Execution this update describes. */
    @Column(name = "workflow_id", nullable = false)
    private UUID workflowId;

    /**
     * Shard copied from the instance after the append transaction's fence.
     * Each server's indexer selects only shards it holds.
     */
    @Column(name = "shard_id", nullable = false)
    private int shardId;

    /**
     * {@code workflow_instance.last_event_id} after the append transaction.
     * The indexer applies the row only when this is greater than the stored value.
     */
    @Column(name = "event_id", nullable = false)
    private long eventId;

    /** Workflow type copied from the instance. Not the idempotency key. */
    @Column(name = "workflow_type", nullable = false, length = 64)
    private String workflowType;

    /** Instance status after the append transaction. */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private WorkflowStatus status;

    /** Instance {@code created_at}. Immutable once the visibility row exists. */
    @Column(name = "start_time", nullable = false)
    private Instant startTime;

    /** Transaction time when the status is terminal; otherwise null. */
    @Column(name = "close_time")
    private Instant closeTime;

    /** Workflow task queue copied from the instance, or null when it has none. */
    @Column(name = "task_queue", length = 255)
    private String taskQueue;

    /** Parent run when this execution is a child; otherwise null. */
    @Column(name = "parent_workflow_id")
    private UUID parentWorkflowId;

    /**
     * Earliest time the indexer may lock this row. {@link Instant#EPOCH} means due.
     * A failed apply sets it to a second past the database clock.
     */
    @Column(name = "not_before", nullable = false)
    private Instant notBefore;
}
