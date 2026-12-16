package com.workflowengine.persistence;

import com.workflowengine.api.StepStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.ColumnTransformer;
import org.hibernate.annotations.DynamicUpdate;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA mapping of {@code workflow_step}: the projection of one activity, plus
 * the pending-activity state for its current attempt. Order is
 * {@code position}, unique per instance together with {@code name}.
 *
 * <p>Admission lays out the definition's forward activities as {@code PENDING}
 * rows. An {@code ACTIVITY_SCHEDULED} event moves the matching row to
 * {@code RUNNING}, or inserts a new row at the next position for an activity
 * the layout does not name (compensations). {@code input_json} stays SQL
 * {@code NULL}. {@code started_at} and {@code completed_at} come from
 * PostgreSQL {@code now()} for the appending transaction.
 * {@code next_attempt_at} and {@code deadline_at} are instants from the engine
 * clock. A {@code RUNNING} row inside its deadline is republished at the same
 * attempt by the recovery scanner. A due deadline records
 * {@code ACTIVITY_TIMED_OUT}. {@code FAILED} is not retried.
 *
 * <p>Not thread-safe. Lombok generates getters, setters, and the JPA constructor.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "workflow_step")
@DynamicUpdate
public class WorkflowStepEntity {

    /** Server-generated primary key. */
    @Id
    @Column(name = "id", nullable = false)
    private UUID id;

    /** Owning instance. */
    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "workflow_instance_id", nullable = false)
    private WorkflowInstanceEntity workflowInstance;

    /** Activity name, unique per instance. */
    @Column(name = "name", nullable = false, length = 64)
    private String name;

    /** Zero-based definition index; unique per instance. */
    @Column(name = "position", nullable = false)
    private int position;

    /** Step lifecycle. */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private StepStatus status;

    /**
     * Set to 1 when {@code ACTIVITY_SCHEDULED} is applied. Phase 23 raises it
     * when a retry attempt is promoted, without a history event. The final
     * outcome event copies this value. 0 while {@code PENDING}.
     */
    @Column(name = "attempt", nullable = false)
    private int attempt;

    /** Phase 1 always null; chaining is a later product decision. */
    @Column(name = "input_json", columnDefinition = "jsonb")
    @ColumnTransformer(write = "?::jsonb")
    private String inputJson;

    /** Activity output JSON, or null. */
    @Column(name = "output_json", columnDefinition = "jsonb")
    @ColumnTransformer(write = "?::jsonb")
    private String outputJson;

    /** Failure message; set on {@code FAILED}. */
    @Column(name = "error", columnDefinition = "text")
    private String error;

    /** Database clock of the transaction that scheduled the activity. */
    @Column(name = "started_at")
    private Instant startedAt;

    /** Database clock of the transaction that recorded the result or timeout. */
    @Column(name = "completed_at")
    private Instant completedAt;

    /**
     * Earliest instant the recovery scanner may republish this {@code RUNNING}
     * attempt. Null means due now. {@code FAILED} rows ignore this.
     */
    @Column(name = "next_attempt_at")
    private Instant nextAttemptAt;

    /**
     * Engine-clock end of the current attempt: schedule time plus the
     * command's start-to-close timeout. Null means no timeout. The timeout
     * poller records {@code ACTIVITY_TIMED_OUT} when this instant is due.
     * Phase 23 clears it while a retry is waiting and sets it again when the
     * next attempt is promoted. That update is matching state, not a new event.
     */
    @Column(name = "deadline_at")
    private Instant deadlineAt;

    /**
     * Engine-clock instant by which the current attempt must heartbeat.
     * Null means this attempt has no heartbeat timeout. Phase 23 matching
     * state: set when the activity is scheduled or promoted, and moved when
     * a heartbeat is stored. A missed deadline fails the attempt with
     * {@code HEARTBEAT_TIMEOUT}. Not a history event.
     */
    @Column(name = "heartbeat_deadline_at")
    private Instant heartbeatDeadlineAt;

    /**
     * Id of the {@code ACTIVITY_SCHEDULED} event that started the current
     * attempt. Result events reference it. Null while {@code PENDING}.
     */
    @Column(name = "scheduled_event_id")
    private Long scheduledEventId;
}
