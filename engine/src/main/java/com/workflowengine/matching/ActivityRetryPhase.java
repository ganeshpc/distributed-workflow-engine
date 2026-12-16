package com.workflowengine.matching;

/**
 * Where one scheduled activity is in its server-side retry schedule.
 *
 * <p>Phase 23 matching state, not a workflow status. {@link #IN_FLIGHT} means a
 * task token is outstanding and a result or a timeout may finish the attempt.
 * {@link #WAITING} means the attempt failed, history was not appended, and the
 * next attempt is published when {@code next_attempt_at} is due on the engine
 * clock. A restart reads the same row.
 */
public enum ActivityRetryPhase {

    /** A worker holds, or may be republished, the current attempt. */
    IN_FLIGHT,

    /** The next attempt waits until {@code next_attempt_at}. No token is outstanding. */
    WAITING
}
