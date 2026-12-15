package com.workflowengine.sdk;

/**
 * Unwinds a workflow thread when replay must stop before the function returns.
 *
 * <p>The driver throws this out of a parked activity call once the next command
 * is not in history, or once a command disagrees with the recorded event. It
 * extends {@link Error} so a workflow {@code catch (Exception)} — the normal
 * way to handle {@link ActivityFailure} — does not swallow it. Workflow code
 * must not catch {@link Throwable} or {@link Error}. A swallowed stop is
 * ignored: the SDK does not append a completion command after it.
 *
 * <p>Used only on the workflow thread, and only as control flow. The stack
 * trace is omitted because this is not a failure. The execution is not closed.
 */
final class DestroyWorkflowThreadError extends Error {

    /**
     * Creates a stop signal with no stack trace and no suppressed exceptions.
     */
    DestroyWorkflowThreadError() {
        super(null, null, false, false);
    }
}
