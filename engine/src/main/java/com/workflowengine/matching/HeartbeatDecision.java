package com.workflowengine.matching;

/**
 * What the engine tells an activity after one heartbeat.
 *
 * <p>Phase 23. Not a history event. {@code accepted} means the details and the
 * time were stored. {@code cancelRequested} means the activity should stop:
 * the execution has a pending cancel, or it is already closed. Immutable.
 *
 * @param accepted true when the heartbeat was stored
 * @param cancelRequested true when the activity should stop
 */
public record HeartbeatDecision(boolean accepted, boolean cancelRequested) {

    /** The token does not name an in-flight attempt. Nothing was stored. */
    public static final HeartbeatDecision REJECTED = new HeartbeatDecision(false, false);

    /** The execution is closed. The activity should stop. Nothing was stored. */
    public static final HeartbeatDecision CLOSED = new HeartbeatDecision(false, true);
}
