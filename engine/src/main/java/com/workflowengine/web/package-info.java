/**
 * HTTP adapters for admit-then-run. Not named {@code api}; that name is the
 * {@code engine-api} module.
 *
 * <p>Request threads validate, persist the admit transaction, and return. They never run
 * {@link com.workflowengine.runtime.WorkflowExecutor}. Clients poll
 * {@code GET /api/v1/workflows/{id}} for a terminal snapshot. Phase 17 adds
 * {@code POST .../signals/{name}} (appends history) and
 * {@code POST .../queries/{name}} (replays on a worker, appends nothing).
 * Phase 20 adds {@code GET /api/v1/workflows}, a visibility list that can lag
 * the point read. There is no cancel or {@code ?wait=}.
 *
 * <p>Error bodies are generic. SQL, stack traces, and connection strings
 * never leave this package.
 */
package com.workflowengine.web;
