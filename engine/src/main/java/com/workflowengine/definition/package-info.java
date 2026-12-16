/**
 * Workflow types registered with the engine.
 *
 * <p>{@code ORDER} is the production type. Phase 19 probe types and the Phase 17
 * {@code TIMER_SIGNAL} type are registered only on the {@code test} profile.
 * Since Phase 14 a registration names the
 * type, its version, and the projection layout; the decisions live in the
 * worker's decider for that type. New types belong here as Spring components
 * implementing {@link com.workflowengine.domain.WorkflowDefinition}, paired with
 * a decider in the worker.
 */
package com.workflowengine.definition;
