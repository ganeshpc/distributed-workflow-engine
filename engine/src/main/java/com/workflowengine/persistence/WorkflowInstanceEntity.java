package com.workflowengine.persistence;

import com.workflowengine.api.WorkflowStatus;
import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OrderBy;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.ColumnTransformer;
import org.hibernate.annotations.Generated;
import org.hibernate.generator.EventType;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * JPA mapping of {@code workflow_instance}: the projection of one execution's
 * history plus that execution's mutable state.
 *
 * <p>Since Phase 14 the source of truth is {@code workflow_event}. The status,
 * current step, output, and error columns are a projection that
 * {@link com.workflowengine.history.WorkflowProjection} updates in the same
 * transaction as each append. The mutable-state columns ({@code last_event_id}
 * and the outstanding workflow task) are bookkeeping for that history: the next
 * event id, and which workflow task is outstanding, when it may be published,
 * and when it times out. At most one workflow task is outstanding.
 * Phase 19 adds the child and continue-as-new links ({@code parent_workflow_id},
 * {@code lineage_id}, {@code continued_from_workflow_id}, {@code continued_workflow_id}).
 * {@code CONTINUED_AS_NEW} is terminal. Phase 23 adds {@code cancel_requested}
 * and the terminal statuses {@code CANCELED} and {@code TERMINATED}.
 *
 * <p>{@code version} is JPA {@code @Version} only. Do not increment it in SQL.
 * Every transaction that appends history changes {@code last_event_id}, so the
 * row is always dirty and {@code @Version} increases by exactly one per append
 * transaction. The happy-path terminal value is 11. Identity is the UUID, not
 * {@code equals}.
 *
 * <p>Timestamps come from PostgreSQL. JSON is stored as text with a jsonb
 * cast. Unique {@code idempotency_key} is required (1..128). This entity is
 * not thread-safe; one persistence context at a time, guarded by {@code @Version}
 * if two writers collide.
 *
 * <p>Lombok generates getters, setters, and the JPA no-arg constructor.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "workflow_instance")
public class WorkflowInstanceEntity {

    /** Server-generated primary key. */
    @Id
    @Column(name = "id", nullable = false)
    private UUID id;

    /** Definition type, currently {@code ORDER}. */
    @Column(name = "type", nullable = false, length = 64)
    private String type;

    /**
     * Workflow task queue this execution was started on. Phase 15 matching
     * state, copied from the definition at admission. Not a history event.
     * Sticky delivery uses a different queue without changing this column.
     */
    @Column(name = "task_queue", nullable = false, length = 128)
    private String taskQueue;

    /** {@code WorkflowDefinition.version()} copied at admit. */
    @Column(name = "definition_version", nullable = false)
    private int definitionVersion;

    /** Instance lifecycle. */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private WorkflowStatus status;

    /** Workflow input JSONB as text. */
    @Column(name = "input_json", nullable = false, columnDefinition = "jsonb")
    @ColumnTransformer(write = "?::jsonb")
    private String inputJson;

    /** Result from the {@code COMPLETE_WORKFLOW} command on {@code COMPLETED}; otherwise null. */
    @Column(name = "output_json", columnDefinition = "jsonb")
    @ColumnTransformer(write = "?::jsonb")
    private String outputJson;

    /** Name of the most recently scheduled activity; null until the first is scheduled. */
    @Column(name = "current_step", length = 64)
    private String currentStep;

    /** Required unique client retry handle. */
    @Column(name = "idempotency_key", nullable = false, length = 128)
    private String idempotencyKey;

    /**
     * Shard this execution lives on, stored at admission and never updated.
     * Phase 21. An HTTP start stores {@code floorMod(id.hashCode(), shardCount)}.
     * A child or a continue-as-new run copies its parent's shard instead, so
     * one lease fences both rows. Only the server that holds this shard may append.
     */
    @Column(name = "shard_id", nullable = false)
    private int shardId;

    /**
     * Optimistic lock. The only incrementer. Do not also write
     * {@code version = version + 1} in SQL.
     */
    @Version
    @Column(name = "version", nullable = false)
    private Integer version;

    /** Error from the {@code FAIL_WORKFLOW} command once the execution closed failed; otherwise null. */
    @Column(name = "error", columnDefinition = "text")
    private String error;

    /**
     * True after {@code WORKFLOW_CANCEL_REQUESTED} has been appended. Phase 23
     * projection of that event. A second cancel sees this flag and appends
     * nothing. Not cleared when the execution later closes as {@code CANCELED}.
     */
    @Column(name = "cancel_requested", nullable = false)
    private boolean cancelRequested;

    /**
     * Id of the newest {@code workflow_event} row for this execution, or 0
     * before admission appends. The next append uses this plus one.
     */
    @Column(name = "last_event_id", nullable = false)
    private long lastEventId;

    /**
     * {@code WORKFLOW_TASK_SCHEDULED} event id of the outstanding workflow task,
     * or null when none is outstanding. A completion that names any other id is
     * stale and is discarded.
     */
    @Column(name = "workflow_task_scheduled_event_id")
    private Long workflowTaskScheduledEventId;

    /**
     * Attempt of the outstanding workflow task: 1 for a new task, plus one per
     * failure or timeout retry. Kept after the task closes so the next retry can
     * count from it; reset to 1 when a new task follows a completed one.
     */
    @Column(name = "workflow_task_attempt", nullable = false)
    private int workflowTaskAttempt;

    /**
     * Engine-clock instant at or after which the outstanding workflow task may be
     * published. Later than the schedule time only for a retry with backoff.
     */
    @Column(name = "workflow_task_dispatch_at")
    private Instant workflowTaskDispatchAt;

    /**
     * Engine-clock instant at which the outstanding workflow task times out:
     * {@code workflow_task_dispatch_at} plus the workflow-task timeout.
     */
    @Column(name = "workflow_task_deadline_at")
    private Instant workflowTaskDeadlineAt;

    /**
     * Run that started this execution, or null when this run is not a child.
     * Set once, from {@code WORKFLOW_ADMITTED}, and copied onto a continue-as-new
     * run so the final close still notifies that parent.
     */
    @Column(name = "parent_workflow_id")
    private UUID parentWorkflowId;

    /**
     * First run in this continue-as-new chain. Equal to {@code id} for a run
     * that was not continued from another. Copied onto each later run.
     */
    @Column(name = "lineage_id", nullable = false)
    private UUID lineageId;

    /**
     * Previous run when this one was started by continue-as-new; otherwise null.
     */
    @Column(name = "continued_from_workflow_id")
    private UUID continuedFromWorkflowId;

    /**
     * Next run when this one closed as {@code CONTINUED_AS_NEW}; otherwise null.
     * Written by the projection from {@code WORKFLOW_CONTINUED_AS_NEW}.
     */
    @Column(name = "continued_workflow_id")
    private UUID continuedWorkflowId;

    /** Insert-time database clock. */
    @Setter(AccessLevel.NONE)
    @Generated(event = EventType.INSERT)
    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;

    /** Database clock on insert and update. */
    @Setter(AccessLevel.NONE)
    @Generated(event = {EventType.INSERT, EventType.UPDATE})
    @Column(name = "updated_at", nullable = false, insertable = false, updatable = false)
    private Instant updatedAt;

    /**
     * Steps in {@code position} order; cascade persist on admit. A step row also
     * holds the pending-activity state for its current attempt
     * ({@code next_attempt_at}, {@code deadline_at}, {@code scheduled_event_id}).
     */
    @OneToMany(mappedBy = "workflowInstance", cascade = CascadeType.PERSIST)
    @OrderBy("position ASC")
    private List<WorkflowStepEntity> steps = new ArrayList<>();

    /**
     * Adds a step and sets the back-reference for JPA.
     *
     * @param step new step; not null
     */
    public void addStep(WorkflowStepEntity step) {
        steps.add(step);
        step.setWorkflowInstance(this);
    }
}
