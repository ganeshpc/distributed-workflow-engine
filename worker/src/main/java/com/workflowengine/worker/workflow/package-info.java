/**
 * Workflow decisions in the worker process.
 *
 * <p>{@link com.workflowengine.worker.workflow.WorkflowTaskListener} consumes a
 * {@link com.workflowengine.api.workflow.WorkflowTask}, asks the
 * {@link com.workflowengine.worker.workflow.WorkflowDecider} for that workflow
 * type to <strong>replay</strong> the task's history, and publishes every command
 * the replay produced. A decider is deterministic decision code: it reads only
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
