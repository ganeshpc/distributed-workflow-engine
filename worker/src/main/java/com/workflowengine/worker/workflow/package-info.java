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
 * production does not. Activities still run through
 * {@link com.workflowengine.worker.TaskListener}; the workflow function never
 * executes them.
 */
package com.workflowengine.worker.workflow;
