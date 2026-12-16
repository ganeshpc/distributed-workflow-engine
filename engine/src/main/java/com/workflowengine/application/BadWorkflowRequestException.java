package com.workflowengine.application;

/**
 * A signal or query request failed validation on the HTTP thread.
 *
 * <p>Mapped to HTTP 400 with a generic body. Nothing is appended. The message
 * is for logs; the client does not see it.
 */
public class BadWorkflowRequestException extends RuntimeException {

    /**
     * @param message what was invalid; not returned to the client
     */
    public BadWorkflowRequestException(String message) {
        super(message);
    }
}
