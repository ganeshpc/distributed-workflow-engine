package com.workflowengine.application;

import java.util.UUID;

/**
 * A signal was sent to an execution that is already {@code COMPLETED},
 * {@code FAILED}, or {@code COMPENSATED}.
 *
 * <p>Mapped to HTTP 409 with a generic body. The signal is not appended.
 * The id is not echoed in the public error payload. Request-thread only.
 */
public class WorkflowClosedException extends RuntimeException {

    /**
     * @param id execution that is already closed; not included in the HTTP body
     */
    public WorkflowClosedException(UUID id) {
        super("workflow is closed");
    }
}
