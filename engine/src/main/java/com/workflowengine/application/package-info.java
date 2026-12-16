/**
 * Admission, query, and request-thread mapping from persistence into snapshots.
 *
 * <p><strong>Admit-then-run</strong> means admit inserts the instance as
 * {@code PENDING} (all steps {@code PENDING}, {@code version = 0}), appends
 * {@code WORKFLOW_ADMITTED} and the first {@code WORKFLOW_TASK_SCHEDULED}, and
 * only after commit submits the dispatcher, which publishes that workflow task
 * on another thread. HTTP may return the admit snapshot without waiting.
 *
 * <p>This package talks to repositories, the history, and
 * {@link com.workflowengine.runtime.WorkflowDispatcher}. Controllers in
 * {@code com.workflowengine.web} must not.
 */
package com.workflowengine.application;
