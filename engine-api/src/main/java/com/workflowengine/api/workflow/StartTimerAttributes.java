package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#START_TIMER} command.
 *
 * <p>The timer id is chosen by workflow code and must be deterministic across
 * replays. The engine records it on {@link HistoryEventType#TIMER_STARTED} and
 * computes the fire time from its own clock plus {@code durationMillis}. The
 * worker's clock is not used. Non-determinism checks compare the id and the
 * duration, not the fire time.
 *
 * <p>Immutable.
 *
 * @param timerId deterministic id, 1..128 characters; not blank
 * @param durationMillis how long after the engine appends the event the timer
 * fires; zero or positive
 */
public record StartTimerAttributes(String timerId, long durationMillis) {

    /** Longest timer id the history column stores. */
    public static final int MAX_TIMER_ID_LENGTH = 128;

    /**
     * Validates the id and the duration.
     *
     * @throws IllegalArgumentException if the id is blank, longer than
     * {@link #MAX_TIMER_ID_LENGTH}, or the duration is negative
     */
    public StartTimerAttributes {
        if (timerId == null || timerId.isBlank() || timerId.length() > MAX_TIMER_ID_LENGTH) {
            throw new IllegalArgumentException("timerId is required (1..128 chars)");
        }
        if (durationMillis < 0) {
            throw new IllegalArgumentException("durationMillis must be >= 0");
        }
    }
}
