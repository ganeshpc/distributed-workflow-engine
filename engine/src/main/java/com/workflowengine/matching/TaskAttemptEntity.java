package com.workflowengine.matching;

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
 * One outstanding task attempt and the token a worker must send back.
 *
 * <p>Phase 15 matching row. The primary key is the token: a random UUID string,
 * not derived from the workflow id. There is at most one row per
 * {@code (workflow, kind, scheduled event, attempt)}. A completion whose token
 * is not in this table is unknown and appends nothing. Deleting the row, which
 * happens in the transaction that accepts the completion or replaces the
 * attempt, makes a reused token unknown too.
 *
 * <p>{@code queue_name} is the Kafka topic suffix for the next publish.
 * {@code normal_queue} is where a sticky attempt falls back.
 * {@code schedule_to_start_deadline_at} is set from the engine clock when the
 * attempt is first routed to the sticky queue. This row is not a history event
 * and it is not the instance projection, so updates here do not change
 * {@code workflow_instance.version}.
 *
 * <p>Not thread-safe. Mutated inside the caller's transaction. Lombok generates
 * the accessors and the JPA constructor. Do not log {@code token} at INFO.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "task_attempt")
public class TaskAttemptEntity {

    /** Unguessable token. Primary key. Never logged at INFO. */
    @Id
    @Column(name = "token", nullable = false, length = 64)
    private String token;

    /** Workflow task or activity task. */
    @Enumerated(EnumType.STRING)
    @Column(name = "kind", nullable = false, length = 16)
    private TaskKind kind;

    /** Queue the next publish uses. Topic suffix. */
    @Column(name = "queue_name", nullable = false, length = 128)
    private String queueName;

    /** Queue a sticky attempt returns to. Equal to {@code queueName} when not sticky. */
    @Column(name = "normal_queue", nullable = false, length = 128)
    private String normalQueue;

    /** Execution this attempt belongs to. */
    @Column(name = "workflow_instance_id", nullable = false)
    private UUID workflowInstanceId;

    /** {@code WORKFLOW_TASK_SCHEDULED} or {@code ACTIVITY_SCHEDULED} event id. */
    @Column(name = "scheduled_event_id", nullable = false)
    private long scheduledEventId;

    /** Attempt number, starting at 1. */
    @Column(name = "attempt", nullable = false)
    private int attempt;

    /** Activity name for {@link TaskKind#ACTIVITY}; null for a workflow task. */
    @Column(name = "activity_name", length = 64)
    private String activityName;

    /** Whether the next publish is sticky, normal, or not yet chosen. */
    @Enumerated(EnumType.STRING)
    @Column(name = "routing", nullable = false, length = 16)
    private TaskRouting routing;

    /**
     * Engine-clock instant by which a sticky delivery must be accepted.
     * Null until the attempt is routed sticky, and null again after fallback.
     */
    @Column(name = "schedule_to_start_deadline_at")
    private Instant scheduleToStartDeadlineAt;
}
