/**
 * Phase 14 workflow decisions in the worker process.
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
 * <p>This is the seam the Phase 16 Java workflow SDK replaces: the SDK will run
 * workflow functions on a replaying workflow thread instead of hand-written
 * deciders. Activities still run through
 * {@link com.workflowengine.worker.TaskListener}; deciders never execute them.
 */
package com.workflowengine.worker.workflow;
