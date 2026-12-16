package com.workflowengine.api.workflow;

import java.util.ArrayList;
import java.util.List;

/**
 * Per-activity retry policy carried on a {@link WorkflowCommandType#SCHEDULE_ACTIVITY} command.
 *
 * <p>Phase 23. The engine, not the workflow function, schedules the retries.
 * Intermediate attempts are matching state: history records only the final
 * {@code ACTIVITY_COMPLETED}, {@code ACTIVITY_FAILED}, or {@code ACTIVITY_TIMED_OUT},
 * and that event's attempt is the attempt that produced the outcome. A null
 * policy on the command means one attempt and no retry, which is what
 * {@code ORDER} sends, so its {@code @Version} counts stay unchanged.
 *
 * <p>{@code maximumAttempts} is the total number of attempts, including the
 * first. Zero means there is no cap. After attempt {@code n} fails with a
 * retryable error, the next attempt waits {@code initialIntervalMillis} for
 * {@code n = 1}, then the previous delay multiplied by {@code backoffCoefficient},
 * capped at {@code maximumIntervalMillis}. The engine clock decides when the
 * wait has elapsed. {@code nonRetryableErrorTypes} are matched against the
 * activity's error type (or its error text when it sent no type) and stop
 * the schedule immediately.
 *
 * <p>Immutable. Safe to share across threads. No I/O.
 *
 * @param initialIntervalMillis delay before the second attempt; zero or positive
 * @param backoffCoefficient multiplier applied to the previous delay; at least 1
 * @param maximumIntervalMillis cap on a single delay; at least the initial interval
 * @param maximumAttempts total attempts, or 0 for no cap
 * @param nonRetryableErrorTypes error types that fail the activity on the first occurrence; never null
 */
public record RetryPolicy(
        long initialIntervalMillis,
        double backoffCoefficient,
        long maximumIntervalMillis,
        int maximumAttempts,
        List<String> nonRetryableErrorTypes
) {

    /**
     * Rejects a negative interval, a coefficient below 1, a maximum below the
     * initial interval, or a negative attempt cap. Copies the error-type list.
     *
     * @throws IllegalArgumentException when a bound is outside its range
     */
    public RetryPolicy {
        if (initialIntervalMillis < 0) {
            throw new IllegalArgumentException("initialIntervalMillis must not be negative");
        }
        if (Double.isNaN(backoffCoefficient) || backoffCoefficient < 1.0d) {
            throw new IllegalArgumentException("backoffCoefficient must be at least 1");
        }
        if (maximumIntervalMillis < initialIntervalMillis) {
            throw new IllegalArgumentException("maximumIntervalMillis must be at least initialIntervalMillis");
        }
        if (maximumAttempts < 0) {
            throw new IllegalArgumentException("maximumAttempts must not be negative");
        }
        if (nonRetryableErrorTypes == null) {
            nonRetryableErrorTypes = List.of();
        } else {
            List<String> copy = new ArrayList<>();
            for (String type : nonRetryableErrorTypes) {
                if (type == null || type.isBlank()) {
                    throw new IllegalArgumentException("nonRetryableErrorTypes must not contain a blank type");
                }
                copy.add(type);
            }
            nonRetryableErrorTypes = List.copyOf(copy);
        }
    }
}
