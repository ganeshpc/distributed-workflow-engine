package com.workflowengine.sdk;

import lombok.Getter;

/**
 * Control-flow signal that closes the current run and starts another.
 *
 * <p>Phase 19. {@link Workflow#continueAsNew} throws this. It extends
 * {@link Error} so a workflow that catches {@link Exception} (the usual
 * activity and child failure path) does not swallow it. The SDK records
 * {@code CONTINUE_AS_NEW} with {@link #inputJson()} and does not also complete
 * the run. Catching {@link Throwable} or {@link Error} would hide the signal
 * and the run would not continue.
 *
 * <p>Thrown on the workflow thread. Immutable. The input must be JSON text;
 * the engine rejects anything else as a bad command.
 */
@Getter
public final class ContinueAsNew extends Error {

    /** Input JSON of the next run. Not blank. */
    private final String inputJson;

    /**
     * Creates the signal.
     *
     * @param inputJson next run's input; not blank
     */
    ContinueAsNew(String inputJson) {
        super("continue-as-new");
        this.inputJson = inputJson;
    }
}
