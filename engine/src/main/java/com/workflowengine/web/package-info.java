/**
 * HTTP adapters for admit-then-run. Not named {@code api}; that name is the
 * {@code engine-api} module.
 *
 * <p>Request threads validate, persist the admit transaction, and return. They never run
 * {@link com.workflowengine.runtime.WorkflowExecutor}. Clients poll
 * {@code GET /api/v1/workflows/{id}} for a terminal snapshot. There is no
 * list, cancel, signal, or {@code ?wait=} in Phase 1.
 *
 * <p>Phase 22: {@link com.workflowengine.web.ApiKeyAuthFilter} requires a bearer
 * API key on every {@code /api/v1} path before the controller runs.
 * {@code /actuator/health} is outside that prefix. Error bodies are generic.
 * SQL, stack traces, connection strings, and credentials never leave this package.
 */
package com.workflowengine.web;
