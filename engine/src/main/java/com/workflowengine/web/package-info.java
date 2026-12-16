/**
 * HTTP adapters for admit-then-run. Not named {@code api}; that name is the
 * {@code engine-api} module.
 *
 * <p>Request threads validate, persist the admit transaction, and return. They never run
 * {@link com.workflowengine.runtime.WorkflowExecutor}. Clients poll
 * {@code GET /api/v1/workflows/{id}} for a terminal snapshot. Phase 17 adds
 * {@code POST .../signals/{name}} (appends history) and
 * {@code POST .../queries/{name}} (replays on a worker, appends nothing, any
 * server). Phase 20 adds {@code GET /api/v1/workflows}, a visibility list that
 * can lag the point read. Phase 23 adds {@code POST .../cancel} and
 * {@code POST .../terminate}. A new key, or a signal, cancel, or terminate for
 * a shard this process does not hold, is 503. There is no {@code ?wait=}.
 *
 * <p>Phase 22: {@link com.workflowengine.web.ApiKeyAuthFilter} requires a bearer
 * API key on every {@code /api/v1} path before the controller runs.
 * {@code /actuator/health} is outside that prefix. Error bodies are generic.
 * SQL, stack traces, connection strings, and credentials never leave this package.
 */
package com.workflowengine.web;
