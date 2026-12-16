/**
 * Phase 14 workflow decisions in the worker process, delivered on Phase 15
 * task queues.
 *
 * <p>{@link com.workflowengine.worker.workflow.WorkflowTaskListener} consumes a
 * {@link com.workflowengine.api.workflow.WorkflowTask} from the queues this
 * worker serves, including its sticky queue. A partial history is appended to
 * {@link com.workflowengine.worker.workflow.StickyHistoryCache} before the
 * {@link com.workflowengine.worker.workflow.WorkflowDecider}
 * <strong>replays</strong> from the first event. The completion echoes the
 * task token and names this worker's sticky queue. A decider is deterministic
 * decision code: it reads only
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
