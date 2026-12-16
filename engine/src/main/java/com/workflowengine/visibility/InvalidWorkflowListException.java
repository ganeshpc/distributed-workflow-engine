package com.workflowengine.visibility;

/**
 * A list request the engine will not run: a bad filter or an opaque token it
 * cannot decode.
 *
 * <p>Thrown on the HTTP request thread. {@link com.workflowengine.web.RestExceptionHandler}
 * maps it to {@code 400} with a generic body. The message is for logs and tests;
 * it is not the HTTP body, and it must not contain SQL or the caller's token.
 *
 * <p>Unchecked. No retry on this thread. Not used by the indexer.
 */
public class InvalidWorkflowListException extends RuntimeException {

    /**
     * @param message which filter failed; not returned to the client
     */
    public InvalidWorkflowListException(String message) {
        super(message);
    }
}
