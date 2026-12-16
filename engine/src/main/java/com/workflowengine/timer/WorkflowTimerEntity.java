package com.workflowengine.timer;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

/**
 * One unfired durable timer.
 *
 * <p>Inserted when {@code TIMER_STARTED} is appended. Deleted when
 * {@code TIMER_FIRED} is appended, in that same transaction, or when the run
 * continues as new and drops the timer. The row is the
 * poller's source of due timers; history remains the source of truth for
 * replay. {@code fireAt} is the engine clock plus the command duration.
 *
 * <p>Not thread-safe. Callers lock the workflow instance before inserting or
 * deleting so two writers cannot fire the same timer. Identity is the key,
 * not {@code equals}.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "workflow_timer")
@IdClass(WorkflowTimerKey.class)
public class WorkflowTimerEntity {

    /** Execution that owns the timer. */
    @Id
    @Column(name = "workflow_instance_id", nullable = false)
    private UUID workflowInstanceId;

    /** {@code TIMER_STARTED} event id. Together with the execution this is the primary key. */
    @Id
    @Column(name = "started_event_id", nullable = false)
    private long startedEventId;

    /** Timer id from the command. Compared on replay. */
    @Column(name = "timer_id", nullable = false, length = 128)
    private String timerId;

    /** Engine-clock instant at which the timer becomes due. */
    @Column(name = "fire_at", nullable = false)
    private Instant fireAt;
}
