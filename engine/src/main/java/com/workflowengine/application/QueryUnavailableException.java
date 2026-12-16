package com.workflowengine.application;

/**
 * A query could not be published, or the wait was interrupted.
 *
 * <p>Mapped to HTTP 503 with a generic body. Nothing was appended. This is
 * not a database-down failure; the broker or the calling thread failed.
 * Request-thread only.
 */
public class QueryUnavailableException extends RuntimeException {

    /**
     * Creates the unavailable failure.
     */
    public QueryUnavailableException() {
        super("query unavailable");
    }
}
