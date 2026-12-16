package com.workflowengine.api.activity;

/**
 * Outcome of one activity invoke. The executor treats {@code success == false}
 * as the step-fail transaction; it never infers failure from a thrown exception because
 * the invoker already converted those.
 *
 * @param success true if the step should become {@code COMPLETED}
 * @param outputJson optional JSON text stored on the step
 * @param error required when {@code success} is false; copied onto instance and step
 * @param errorType classification the retry policy matches; null means the engine
 * uses {@code error} as the type. Phase 23. Not logged by itself at INFO
 */
public record ActivityResult(
        boolean success,
        String outputJson,
        String error,
        String errorType
) {

    /**
     * A result whose error type is the {@code error} text.
     *
     * <p>Stubs that predate Phase 23 use this shape. The engine treats a null
     * type as the error text when it decides whether the failure is retryable.
     *
     * @param success true if the step should become {@code COMPLETED}
     * @param outputJson optional JSON text stored on the step
     * @param error required when {@code success} is false
     */
    public ActivityResult(boolean success, String outputJson, String error) {
        this(success, outputJson, error, null);
    }
}
