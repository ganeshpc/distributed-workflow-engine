/**
 * Phase 16 workflow decisions in the worker process, delivered on Phase 15
 * task queues.
 *
 * <p>{@link com.workflowengine.worker.workflow.WorkflowTaskListener} consumes a
 * {@link com.workflowengine.api.workflow.WorkflowTask} from the queues this
 * worker serves, including its sticky queue. A partial history is appended to
 * {@link com.workflowengine.worker.workflow.StickyHistoryCache} before the
 * {@link com.workflowengine.worker.workflow.WorkflowDecider}
 * <strong>replays</strong> the cached prefix plus the new events from the
 * first event. The completion echoes the
 * task token and names this worker's sticky queue. A decider is deterministic
 * decision code: it reads only
 * the history and the workflow input, never a clock, a random value, a database,
 * or the network. The engine compares the commands with recorded history and
 * appends only those that extend it.
 *
 * <p>Phase 16 runs that replay through the workflow SDK.
 * {@link com.workflowengine.worker.workflow.OrderWorkflowDecider} is a thin
 * adapter: {@link com.workflowengine.worker.workflow.OrderWorkflowImpl} is the
 * saga, on a workflow-sdk thread, and compensation is a try/catch in that
 * function. {@link com.workflowengine.worker.workflow.OrderChange} can deploy
 * {@link com.workflowengine.worker.workflow.VersionedOrderWorkflow} for a test;
 * production does not. Phase 19 probe functions ({@code PARENT_CHILD},
 * {@code CHILD_ECHO}, {@code CONTINUE_RUN}) are registered only on the
 * {@code test} profile. A new run, child or continued, has its own id, so
 * {@link com.workflowengine.worker.workflow.StickyHistoryCache} does not reuse
 * another run's prefix. Activities still run through
 * {@link com.workflowengine.worker.TaskListener}; the workflow function never
 * executes them. Phase 17 adds
 * {@link com.workflowengine.worker.workflow.QueryTaskListener} on
 * {@code workflow.queries.<queue>}. That listener is not the workflow-task
 * consumer. A query replays the function and runs a query handler. It does
 * not append history. {@code TIMER_SIGNAL} is registered only on the
 * {@code test} profile.
 */
package com.workflowengine.worker.workflow;
