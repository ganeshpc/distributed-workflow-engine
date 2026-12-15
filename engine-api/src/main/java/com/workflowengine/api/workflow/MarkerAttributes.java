package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#RECORD_MARKER} command.
 *
 * <p>A marker is the Phase 18 version record. Workflow code asks
 * {@code Workflow.getVersion} for a change id. The first time that call extends
 * history, the worker returns this command with {@code version} equal to the
 * code's maximum supported version. Replay of that history returns the same
 * version. The change id is stored on {@code workflow_event.step_name} and
 * replayed as {@link HistoryEvent#activityName()}. The version is stored on
 * {@code workflow_event.attempt} and replayed as {@link HistoryEvent#attempt()}.
 * Neither column is new. The id is limited to 64 characters because
 * {@code step_name} is {@code VARCHAR(64)}.
 *
 * <p>Immutable. A missing marker is not represented here: replay of history
 * written before the call existed returns the SDK's default version and emits
 * no command. This type does not read a clock.
 *
 * @param changeId stable name of the code change; 1..64 characters, not blank
 * @param version version the code chose for this change; any {@code int},
 * including a negative maximum when that is what the code supports
 */
public record MarkerAttributes(String changeId, int version) {

    /** Maximum change-id length. Matches {@code workflow_event.step_name}. */
    public static final int MAX_CHANGE_ID_LENGTH = 64;

    /**
     * Rejects a blank or over-long change id.
     *
     * @throws IllegalArgumentException if {@code changeId} is null, blank, or
     * longer than {@link #MAX_CHANGE_ID_LENGTH}
     */
    public MarkerAttributes {
        if (changeId == null || changeId.isBlank() || changeId.length() > MAX_CHANGE_ID_LENGTH) {
            throw new IllegalArgumentException(
                    "changeId must be 1.." + MAX_CHANGE_ID_LENGTH + " characters");
        }
    }
}
