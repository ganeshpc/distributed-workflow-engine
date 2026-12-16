package com.workflowengine.api.workflow;

/**
 * Attributes of a {@link WorkflowCommandType#CONTINUE_AS_NEW} command.
 *
 * <p>The engine closes the current run as {@code CONTINUED_AS_NEW} and, in
 * that same transaction, admits a new run whose input is {@code inputJson}
 * and whose history is empty apart from admission. The new run is how an
 * execution bounds its history: state crosses the boundary only in this
 * string, which the workflow function builds. Replay must pass the same text.
 *
 * <p>Immutable. The input is stored as JSONB, so it must be JSON text.
 *
 * @param inputJson input of the next run; not blank
 */
public record ContinueAsNewAttributes(String inputJson) {

    /**
     * Validates the next run's input.
     *
     * @throws IllegalArgumentException if the input is blank
     */
    public ContinueAsNewAttributes {
        if (inputJson == null || inputJson.isBlank()) {
            throw new IllegalArgumentException("inputJson is required");
        }
    }
}
