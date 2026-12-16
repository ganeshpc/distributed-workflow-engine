/**
 * HTTP adapters for admit-then-run. Not named {@code api}; that name is the
 * {@code engine-api} module.
 *
 * <p>Request threads validate, persist the admit transaction, and return. They never run
 * {@link com.workflowengine.runtime.WorkflowExecutor}. Clients poll
 * {@code GET /api/v1/workflows/{id}} for a terminal snapshot. Phase 20 adds
 * {@code GET /api/v1/workflows}, a visibility list that can lag that point read.
 * A new key when this process holds no shard is 503. There is no cancel, signal, or {@code ?wait=}.
 *
 * <p>Error bodies are generic. SQL, stack traces, and connection strings
 * never leave this package.
 */
package com.workflowengine.web;
