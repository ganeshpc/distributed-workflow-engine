package com.workflowengine.web;

/**
 * HTTP body of a successful query.
 *
 * <p>The result is the query handler's string. It is not a projection field
 * and it is not written to history. Null when the handler returned null.
 *
 * @param result handler return value; may be null
 */
public record QueryResponse(String result) {
}
