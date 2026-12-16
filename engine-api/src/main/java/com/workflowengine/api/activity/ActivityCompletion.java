package com.workflowengine.api.activity;

import java.util.UUID;

/**
 * Result a worker publishes after {@link Activity#execute(ActivityContext)}.
 *
 * <p>The identity is {@code (workflowId, stepName, attempt)} plus, since Phase
 * 15, {@code taskToken}. Phase 5 republishes the same attempt when a task is
 * lost, with the same token. The engine applies this only when the token still
 * names that running attempt. A later completion, including one that arrives
 * after a timeout or reuses a consumed token, is discarded and appends nothing.
 *
 * <p>Immutable. JSON text on the result topic. No Spring or Jackson types.
 *
 * @param workflowId instance id
 * @param stepName step that ran
 * @param attempt attempt on the task; not incremented by redelivery
 * @param success false when the activity failed or the worker caught an exception
 * @param outputJson activity output JSON text, or null
 * @param error failure text, or null on success
 * @param taskToken token from the {@link ActivityTask}; null is discarded by the engine
 * @param errorType retry-policy classification; null means the engine uses {@code error}
 */
public record ActivityCompletion(
        UUID workflowId,
        String stepName,
        int attempt,
        boolean success,
        String outputJson,
        String error,
        String taskToken,
        String errorType
) {

    /**
     * A result with a token and no error type.
     *
     * <p>The error type falls back to {@code error} inside the engine. Production
     * workers that classify failures use the canonical constructor.
     *
     * @param workflowId instance id
     * @param stepName step that ran
     * @param attempt attempt on the task
     * @param success false when the activity failed
     * @param outputJson output JSON text, or null
     * @param error failure text, or null on success
     * @param taskToken token from the task; null is discarded by the engine
     */
    public ActivityCompletion(
            UUID workflowId,
            String stepName,
            int attempt,
            boolean success,
            String outputJson,
            String error,
            String taskToken
    ) {
        this(workflowId, stepName, attempt, success, outputJson, error, taskToken, null);
    }

    /**
     * A result without a token or an error type.
     *
     * <p>The engine discards it. Production workers copy the token from the task.
     *
     * @param workflowId instance id
     * @param stepName step that ran
     * @param attempt attempt on the task
     * @param success false when the activity failed
     * @param outputJson output JSON text, or null
     * @param error failure text, or null on success
     */
    public ActivityCompletion(
            UUID workflowId,
            String stepName,
            int attempt,
            boolean success,
            String outputJson,
            String error
    ) {
        this(workflowId, stepName, attempt, success, outputJson, error, null, null);
    }
}
