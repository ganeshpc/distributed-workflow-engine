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
 * {@link com.workflowengine.runtime.WorkflowDispatcher}. Phase 17 adds
 * {@link com.workflowengine.application.SignalWorkflowService} and
 * {@link com.workflowengine.application.QueryWorkflowService}. A signal is
 * appended under the instance lock. A query reads history and waits for a
 * worker; it does not append. Phase 23 adds
 * {@link com.workflowengine.application.CancelWorkflowService} (cooperative,
 * 202 the first time and 200 when a cancel is already pending) and
 * {@link com.workflowengine.application.TerminateWorkflowService} (closes
 * immediately). A signal, cancel, or terminate for a shard this process does
 * not hold is rejected and appends nothing. Controllers in
 * {@code com.workflowengine.web} must not talk to the executor directly.
 */
package com.workflowengine.application;
