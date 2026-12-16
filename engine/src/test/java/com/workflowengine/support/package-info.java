/**
 * Shared test helpers that poll committed workflow state, move the engine clock,
 * start the test Kafka broker and worker, or fail a class that leaves a project
 * thread running.
 *
 * <p>Tests wait on {@code GET} or a repository load until {@code COMPLETED} or
 * {@code FAILED}. They must not block the request thread with {@code ?wait=}.
 */
package com.workflowengine.support;
