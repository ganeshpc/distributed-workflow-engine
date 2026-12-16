package com.workflowengine.api.activity;

/**
 * One activity heartbeat on the Phase 15 carrier.
 *
 * <p>The worker publishes this on {@code activity.heartbeats}, keyed by
 * {@code taskToken}. The engine records the time and {@code detailsJson} in
 * matching state and does not append a history event. The reply is an
 * {@link ActivityHeartbeatResponse} correlated by {@code replyToken}.
 *
 * <p>Immutable. JSON text. No Spring or Jackson types. The token is not logged.
 *
 * @param taskToken token of the outstanding activity attempt; not blank
 * @param detailsJson progress JSON from the activity; may be null; not logged at INFO
 * @param replyToken id the worker waits on; not blank
 */
public record ActivityHeartbeat(String taskToken, String detailsJson, String replyToken) {

    /**
     * Rejects a blank token or reply id, and details larger than 64 KB.
     *
     * @throws IllegalArgumentException when a required field is blank or the details are too large
     */
    public ActivityHeartbeat {
        if (taskToken == null || taskToken.isBlank()) {
            throw new IllegalArgumentException("taskToken is required");
        }
        if (replyToken == null || replyToken.isBlank()) {
            throw new IllegalArgumentException("replyToken is required");
        }
        if (detailsJson != null && detailsJson.length() > 65_536) {
            throw new IllegalArgumentException("heartbeat details exceed 65536 characters");
        }
    }
}
