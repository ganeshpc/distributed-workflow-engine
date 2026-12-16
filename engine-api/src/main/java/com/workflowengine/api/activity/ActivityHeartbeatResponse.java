package com.workflowengine.api.activity;

/**
 * The engine's reply to one {@link ActivityHeartbeat}.
 *
 * <p>Published on {@code activity.heartbeat.results}. {@code cancelRequested}
 * is true when the execution has a pending
 * {@code WORKFLOW_CANCEL_REQUESTED} or has already been closed by terminate,
 * so the activity can stop. {@code accepted} is false when the token is
 * unknown, stale, or the attempt is no longer in flight; the details were
 * not stored. Nothing in this record is a history event.
 *
 * <p>Immutable. The worker correlates on {@code replyToken}.
 *
 * @param replyToken id from the heartbeat request; not blank
 * @param accepted true when the engine stored the heartbeat
 * @param cancelRequested true when the activity should stop for cancellation or termination
 */
public record ActivityHeartbeatResponse(String replyToken, boolean accepted, boolean cancelRequested) {

    /**
     * Rejects a blank reply id.
     *
     * @throws IllegalArgumentException when {@code replyToken} is blank
     */
    public ActivityHeartbeatResponse {
        if (replyToken == null || replyToken.isBlank()) {
            throw new IllegalArgumentException("replyToken is required");
        }
    }
}
