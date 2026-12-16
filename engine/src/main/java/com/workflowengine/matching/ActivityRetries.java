package com.workflowengine.matching;

import com.workflowengine.api.workflow.RetryPolicy;
import com.workflowengine.api.workflow.ScheduleActivityAttributes;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowStepEntity;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Durable retry and heartbeat state for one scheduled activity.
 *
 * <p>Phase 23. A <strong>retry schedule</strong> is this row, not a history
 * event. The workflow scheduled the activity once. The server runs further
 * attempts from the policy on that command. After a retryable failure the row
 * moves to {@link ActivityRetryPhase#WAITING} and {@code next_attempt_at} is
 * the engine clock plus the backoff. A restart that finds the row still
 * waiting publishes the next attempt when that instant is due, and cannot
 * publish it twice because the phase changes to {@link ActivityRetryPhase#IN_FLIGHT}
 * in the same transaction as the new token. History records only the final
 * outcome, with that attempt's number.
 *
 * <p>Backoff after attempt {@code n} (1-based) is {@code initialIntervalMillis}
 * when {@code n} is 1, otherwise the previous delay times
 * {@code backoffCoefficient}, capped at {@code maximumIntervalMillis}.
 * {@code maximumAttempts} of 0 means no cap. A null policy is stored as one
 * attempt, so {@code ORDER} still records the first failure. An error type in
 * {@code nonRetryableErrorTypes} is final even when attempts remain. A blank
 * error type uses the error text.
 *
 * <p>Must be called inside the caller's transaction ({@code MANDATORY}), which
 * holds the instance lock. Spring singleton. Heartbeat details are not logged.
 */
@Service
public class ActivityRetries {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {
    };

    private final ActivityRetryRepository rows;

    /**
     * Builds the retry store.
     *
     * @param rows retry table
     */
    public ActivityRetries(ActivityRetryRepository rows) {
        this.rows = rows;
    }

    /**
     * Inserts the row for an activity that was just scheduled.
     *
     * <p>A null retry policy is one attempt. A heartbeat timeout sets
     * {@code heartbeat_deadline_at} on the step from {@code now}.
     *
     * @param instance execution; locked by the caller
     * @param step running projection row whose scheduled event id is set
     * @param attributes command attributes; not null
     * @param now engine clock
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void open(WorkflowInstanceEntity instance, WorkflowStepEntity step, ScheduleActivityAttributes attributes, Instant now) {
        RetryPolicy policy = attributes.retryPolicy();
        ActivityRetryEntity row = new ActivityRetryEntity();
        row.setWorkflowInstanceId(instance.getId());
        row.setScheduledEventId(step.getScheduledEventId());
        row.setActivityName(step.getName());
        row.setAttempt(step.getAttempt());
        row.setPhase(ActivityRetryPhase.IN_FLIGHT);
        row.setHeartbeatTimeoutMs(attributes.heartbeatTimeoutMillis());
        row.setInitialIntervalMs(policy == null ? 0L : policy.initialIntervalMillis());
        row.setBackoffCoefficient(policy == null ? 1.0d : policy.backoffCoefficient());
        row.setMaximumIntervalMs(policy == null ? 0L : policy.maximumIntervalMillis());
        row.setMaximumAttempts(policy == null ? 1 : policy.maximumAttempts());
        row.setNonRetryableTypes(writeTypes(policy == null ? List.of() : policy.nonRetryableErrorTypes()));
        row.setStartToCloseMs(attributes.startToCloseTimeoutMillis());
        row.setStartedAt(now);
        rows.save(row);
        if (attributes.heartbeatTimeoutMillis() != null) {
            step.setHeartbeatDeadlineAt(now.plusMillis(attributes.heartbeatTimeoutMillis()));
        }
    }

    /**
     * The retry row for one scheduled activity.
     *
     * @param instance execution
     * @param scheduledEventId {@code ACTIVITY_SCHEDULED} id; null when the step has none
     * @return the row, or null when this activity has no retry state
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public ActivityRetryEntity find(WorkflowInstanceEntity instance, Long scheduledEventId) {
        if (scheduledEventId == null) {
            return null;
        }
        return rows.findById(new ActivityRetryKey(instance.getId(), scheduledEventId)).orElse(null);
    }

    /**
     * Whether {@code row} is waiting to publish another attempt.
     *
     * @param row retry row; null is not waiting
     * @return true when republish of the current token must not run
     */
    public boolean waiting(ActivityRetryEntity row) {
        return row != null && row.getPhase() == ActivityRetryPhase.WAITING;
    }

    /**
     * Schedules another attempt when the policy allows it.
     *
     * <p>On success the row is {@link ActivityRetryPhase#WAITING}, the current
     * token must be consumed by the caller, and the step deadlines are cleared
     * so the wait is not also a start-to-close timeout. History is not appended.
     * The attempt number stays on the failed attempt until
     * {@link #promote} advances it.
     *
     * @param row in-flight retry row; null means no retry
     * @param step running step
     * @param error failure text
     * @param errorType error type, or null to use {@code error}
     * @param now engine clock
     * @return true when the caller must not append a final outcome
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean scheduleRetry(ActivityRetryEntity row, WorkflowStepEntity step, String error, String errorType, Instant now) {
        if (row == null || row.getPhase() != ActivityRetryPhase.IN_FLIGHT || !retryable(row, error, errorType)) {
            return false;
        }
        row.setPhase(ActivityRetryPhase.WAITING);
        row.setNextAttemptAt(now.plusMillis(backoffMillis(row)));
        row.setLastError(error);
        row.setLastErrorType(errorType);
        step.setDeadlineAt(null);
        step.setHeartbeatDeadlineAt(null);
        step.setNextAttemptAt(row.getNextAttemptAt());
        return true;
    }

    /**
     * Deletes the row because the final outcome was appended.
     *
     * @param row row to drop; null is ignored
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void finish(ActivityRetryEntity row) {
        if (row != null) {
            rows.delete(row);
        }
    }

    /**
     * Deletes every retry row for an execution that was terminated.
     *
     * @param instance locked execution
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void deleteAll(WorkflowInstanceEntity instance) {
        rows.deleteAll(rows.findByWorkflowInstanceId(instance.getId()));
    }

    /**
     * Stores a heartbeat and moves the step's heartbeat deadline.
     *
     * <p>Does not append history and does not change {@code @Version}. Details
     * are kept for the next attempt. A null timeout leaves the deadline null.
     *
     * @param row in-flight row; not null
     * @param step running step
     * @param details progress JSON; may be null; not logged
     * @param now engine clock
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void recordHeartbeat(ActivityRetryEntity row, WorkflowStepEntity step, String details, Instant now) {
        row.setLastHeartbeatAt(now);
        row.setHeartbeatDetails(details);
        if (row.getHeartbeatTimeoutMs() != null) {
            step.setHeartbeatDeadlineAt(now.plusMillis(row.getHeartbeatTimeoutMs()));
        }
    }

    /**
     * Advances one due waiting row to the next in-flight attempt.
     *
     * <p>The caller mints the token and publishes after commit. Heartbeat
     * details are kept. {@code last_heartbeat_at} is cleared so the new
     * attempt's deadline starts at {@code now}. A second call finds the row
     * in flight and must not be given this row again.
     *
     * @param row waiting row whose {@code next_attempt_at} is due
     * @param step running step
     * @param now engine clock
     * @param republishAfter delay before the new attempt may be republished
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void promote(ActivityRetryEntity row, WorkflowStepEntity step, Instant now, Duration republishAfter) {
        row.setAttempt(row.getAttempt() + 1);
        row.setPhase(ActivityRetryPhase.IN_FLIGHT);
        row.setStartedAt(now);
        row.setLastHeartbeatAt(null);
        row.setNextAttemptAt(null);
        step.setAttempt(row.getAttempt());
        step.setStatus(com.workflowengine.api.StepStatus.RUNNING);
        step.setDeadlineAt(row.getStartToCloseMs() == null ? null : now.plusMillis(row.getStartToCloseMs()));
        step.setHeartbeatDeadlineAt(row.getHeartbeatTimeoutMs() == null ? null : now.plusMillis(row.getHeartbeatTimeoutMs()));
        step.setNextAttemptAt(republishAfter.isZero() ? null : now.plus(republishAfter));
        step.setError(null);
        step.setCompletedAt(null);
    }

    /**
     * Delay before the attempt after the one {@code row} currently names.
     *
     * <p>Attempt 1 uses the initial interval. Each later failure multiplies
     * the previous delay by the coefficient and caps it.
     *
     * @param row retry row whose {@code attempt} is the one that just failed
     * @return delay in milliseconds; never negative
     */
    public static long backoffMillis(ActivityRetryEntity row) {
        long delay = Math.max(row.getInitialIntervalMs(), 0L);
        long max = Math.max(row.getMaximumIntervalMs(), delay);
        double coefficient = row.getBackoffCoefficient();
        for (int i = 1; i < row.getAttempt(); i++) {
            double next = delay * coefficient;
            if (Double.isInfinite(next) || next >= max) {
                return max;
            }
            delay = (long) next;
        }
        return Math.min(delay, max);
    }

    /**
     * Whether another attempt is allowed for this failure.
     *
     * @param row in-flight row
     * @param error failure text; may be null
     * @param errorType error type; blank means {@code error} is the type
     * @return false when the attempt cap is exhausted or the type is non-retryable
     */
    private boolean retryable(ActivityRetryEntity row, String error, String errorType) {
        if (row.getMaximumAttempts() != 0 && row.getAttempt() >= row.getMaximumAttempts()) {
            return false;
        }
        String type = errorType == null || errorType.isBlank() ? error : errorType;
        return type == null || !readTypes(row.getNonRetryableTypes()).contains(type);
    }

    private static String writeTypes(List<String> types) {
        try {
            return JSON.writeValueAsString(types);
        } catch (JacksonException ex) {
            throw new IllegalStateException("cannot write retry error types", ex);
        }
    }

    private static List<String> readTypes(String json) {
        try {
            List<String> types = JSON.readValue(json, STRING_LIST);
            return types == null ? List.of() : types;
        } catch (JacksonException ex) {
            throw new IllegalStateException("cannot read retry error types", ex);
        }
    }
}
