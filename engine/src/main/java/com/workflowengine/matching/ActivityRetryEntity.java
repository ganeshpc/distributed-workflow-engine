package com.workflowengine.matching;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.IdClass;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.util.UUID;

/**
 * Server-side retry and heartbeat state for one scheduled activity.
 *
 * <p>Phase 23. One row per {@code ACTIVITY_SCHEDULED} event, not per attempt.
 * The engine updates it when an attempt fails and the activity's
 * {@link com.workflowengine.api.workflow.RetryPolicy} allows another try, and
 * when the worker heartbeats. Those updates are not history events, and they
 * do not change {@code workflow_instance.version}. The final attempt is the
 * one copied onto {@code ACTIVITY_COMPLETED}, {@code ACTIVITY_FAILED}, or
 * {@code ACTIVITY_TIMED_OUT}. The row is deleted in that same transaction.
 *
 * <p>{@code maximumAttempts} of 0 means there is no cap. A null policy at
 * schedule time is stored as one attempt, which is how {@code ORDER} keeps a
 * single recorded outcome. {@code heartbeatDetails} from the last heartbeat
 * are copied onto the next attempt's task. They are not logged at INFO.
 *
 * <p>Not thread-safe. Mutated inside the caller's transaction, which already
 * holds the instance row lock. Lombok generates the accessors.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "activity_retry")
@IdClass(ActivityRetryKey.class)
public class ActivityRetryEntity {

    /** Execution this schedule belongs to. */
    @Id
    @Column(name = "workflow_instance_id", nullable = false)
    private UUID workflowInstanceId;

    /** {@code ACTIVITY_SCHEDULED} event id. Stable across attempts. */
    @Id
    @Column(name = "scheduled_event_id", nullable = false)
    private long scheduledEventId;

    /** Activity name. The same name the projection row uses. */
    @Column(name = "activity_name", nullable = false, length = 64)
    private String activityName;

    /** Attempt currently in flight, or the attempt that just failed while {@link ActivityRetryPhase#WAITING}. */
    @Column(name = "attempt", nullable = false)
    private int attempt;

    /** Whether a token is outstanding or the next attempt is waiting. */
    @Enumerated(EnumType.STRING)
    @Column(name = "phase", nullable = false, length = 16)
    private ActivityRetryPhase phase;

    /**
     * When {@link ActivityRetryPhase#WAITING}, the engine-clock instant the
     * next attempt may be published. Null while {@link ActivityRetryPhase#IN_FLIGHT}.
     */
    @Column(name = "next_attempt_at")
    private Instant nextAttemptAt;

    /** Heartbeat deadline length in milliseconds. Null means no heartbeat timeout. */
    @Column(name = "heartbeat_timeout_ms")
    private Long heartbeatTimeoutMs;

    /** Engine-clock time of the last heartbeat on the current attempt. Null when none has arrived. */
    @Column(name = "last_heartbeat_at")
    private Instant lastHeartbeatAt;

    /** Details from the last heartbeat. Kept for the next attempt. Not logged at INFO. */
    @Column(name = "heartbeat_details")
    private String heartbeatDetails;

    /** Delay before the second attempt, in milliseconds. */
    @Column(name = "initial_interval_ms", nullable = false)
    private long initialIntervalMs;

    /** Multiplier applied to the previous delay. At least 1. */
    @Column(name = "backoff_coefficient", nullable = false)
    private double backoffCoefficient;

    /** Cap on one delay, in milliseconds. */
    @Column(name = "maximum_interval_ms", nullable = false)
    private long maximumIntervalMs;

    /** Total attempts including the first. 0 means no cap. */
    @Column(name = "maximum_attempts", nullable = false)
    private int maximumAttempts;

    /** JSON array of error types that are not retried. Never null. */
    @Column(name = "non_retryable_types", nullable = false)
    private String nonRetryableTypes;

    /** Error text of the attempt that entered {@link ActivityRetryPhase#WAITING}. */
    @Column(name = "last_error")
    private String lastError;

    /** Error type of that attempt. */
    @Column(name = "last_error_type")
    private String lastErrorType;

    /** Start-to-close timeout copied from the command. Null means no deadline. */
    @Column(name = "start_to_close_ms")
    private Long startToCloseMs;

    /** Engine-clock start of the current in-flight attempt. */
    @Column(name = "started_at", nullable = false)
    private Instant startedAt;
}
