package com.workflowengine.history;

import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.workflow.HistoryEventType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.ColumnTransformer;
import org.hibernate.annotations.Generated;
import org.hibernate.generator.EventType;

import java.time.Instant;
import java.util.UUID;

/**
 * One append-only row in {@code workflow_event}, the source of truth for an
 * execution since Phase 14. The projection tables are updated in the same
 * transaction. Rows are never updated or deleted.
 *
 * <p>{@code instanceStatus} and {@code stepStatus} record the projection after
 * this event was applied. They are a convenience for reading the log; replay
 * uses only the event type, references, payload, error, and timeout, which
 * {@link WorkflowHistory#toApi} copies into a
 * {@link com.workflowengine.api.workflow.HistoryEvent}.
 *
 * <p>{@code created_at} is assigned by PostgreSQL. Callers must not compare it
 * to {@code Instant.now()}. The type is not thread-safe; it lives in one
 * persistence context.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "workflow_event")
@IdClass(WorkflowEventKey.class)
public class WorkflowEventEntity {

    /** Workflow execution. Together with {@code eventId} this is the primary key. */
    @Id
    @Column(name = "workflow_instance_id", nullable = false)
    private UUID workflowInstanceId;

    /** Monotonic id within the execution, starting at 1. */
    @Id
    @Column(name = "event_id", nullable = false)
    private long eventId;

    /** What the transition committed. */
    @Enumerated(EnumType.STRING)
    @Column(name = "event_type", nullable = false, length = 64)
    private HistoryEventType eventType;

    /** Activity name for {@code ACTIVITY_*} events; null otherwise. */
    @Column(name = "step_name", length = 64)
    private String stepName;

    /** {@code workflow_step.position} when {@code stepName} is set. */
    @Column(name = "step_position")
    private Integer stepPosition;

    /** Workflow-task attempt on {@code WORKFLOW_TASK_*} events; activity attempt on {@code ACTIVITY_*} events. */
    @Column(name = "attempt")
    private Integer attempt;

    /** Instance status after this event was applied. */
    @Enumerated(EnumType.STRING)
    @Column(name = "instance_status", nullable = false, length = 32)
    private WorkflowStatus instanceStatus;

    /** Step status after this event, or null when the event does not name a step. */
    @Enumerated(EnumType.STRING)
    @Column(name = "step_status", length = 32)
    private StepStatus stepStatus;

    /** Failure text on failed or timed-out events and on {@code WORKFLOW_FAILED}; otherwise null. */
    @Column(name = "error")
    private String error;

    /** Human-readable explanation, such as which command disagreed with history. Not replayed. */
    @Column(name = "detail")
    private String detail;

    /**
     * Event this one answers: the {@code ACTIVITY_SCHEDULED} id for an activity
     * result or timeout, the {@code WORKFLOW_TASK_SCHEDULED} id for a
     * workflow-task result or timeout; null otherwise.
     */
    @Column(name = "scheduled_event_id")
    private Long scheduledEventId;

    /**
     * JSON payload replay needs: workflow input on {@code WORKFLOW_ADMITTED},
     * activity output, the workflow result, a signal body, child input or result,
     * or the input passed to the next run on {@code WORKFLOW_CONTINUED_AS_NEW}.
     * Never logged at INFO.
     */
    @Column(name = "payload_json", columnDefinition = "jsonb")
    @ColumnTransformer(write = "?::jsonb")
    private String payloadJson;

    /** Start-to-close timeout on {@code ACTIVITY_SCHEDULED}, or the timer duration on {@code TIMER_STARTED}. */
    @Column(name = "timeout_ms")
    private Long timeoutMs;

    /**
     * Timer id on {@code TIMER_STARTED} and {@code TIMER_FIRED}, or the signal
     * name on {@code WORKFLOW_SIGNALED}. Null on every other event.
     */
    @Column(name = "event_name", length = 128)
    private String eventName;

    /**
     * Engine-clock fire time of {@code TIMER_STARTED}. Not a database default.
     * Null on every other event. Workflow code must not branch on it.
     */
    @Column(name = "fire_at")
    private Instant fireAt;

    /**
     * Parent run recorded on the child's {@code WORKFLOW_ADMITTED}; null on every
     * other event and on a root run.
     */
    @Column(name = "parent_workflow_id")
    private UUID parentWorkflowId;

    /**
     * The other run this event names: the child on {@code CHILD_WORKFLOW_*}, the
     * previous run on a continued {@code WORKFLOW_ADMITTED}, the next run on
     * {@code WORKFLOW_CONTINUED_AS_NEW}. Null when the event has no link.
     */
    @Column(name = "related_workflow_id")
    private UUID relatedWorkflowId;

    /** Child workflow type on {@code CHILD_WORKFLOW_STARTED}; null otherwise. */
    @Column(name = "workflow_type", length = 64)
    private String workflowType;

    /**
     * History server that appended this event (Phase 21). Not replayed. Null
     * only on rows written before shard ownership existed.
     */
    @Column(name = "owner_id", length = 128)
    private String ownerId;

    /** Database insert time. Not written by the application. */
    @Setter(AccessLevel.NONE)
    @Generated(event = EventType.INSERT)
    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;
}
