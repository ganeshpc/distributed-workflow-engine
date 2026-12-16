package com.workflowengine.application;

/**
 * No worker answered a query within {@code workflow.query.timeout-ms}.
 *
 * <p>Mapped to HTTP 504 with a generic body. Nothing was appended. The client
 * can retry. Request-thread only.
 */
public class QueryTimeoutException extends RuntimeException {

    /**
     * Creates the timeout failure.
     */
    public QueryTimeoutException() {
        super("query timed out");
    }
}
