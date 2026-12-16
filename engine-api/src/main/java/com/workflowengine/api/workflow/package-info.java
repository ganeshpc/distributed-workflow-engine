/**
 * Phase 14 workflow-task contracts shared by the engine and the worker.
 *
 * <p>A <strong>workflow task</strong> is the server's request that a worker make
 * the next decision for one execution. The engine schedules one by appending
 * {@link com.workflowengine.api.workflow.HistoryEventType#WORKFLOW_TASK_SCHEDULED}
 * and publishes a {@link com.workflowengine.api.workflow.WorkflowTask} that carries
 * the recorded history up to that event. At most one workflow task is outstanding
 * per execution.
 *
 * <p><strong>Replay</strong> means the worker re-executes the workflow's decision
 * code from the first event every time, feeding it the recorded results. Decision
 * code is deterministic: the same history always yields the same
 * {@link com.workflowengine.api.workflow.WorkflowCommand} list. The worker returns
 * every command the replay produced, from the beginning, in a
 * {@link com.workflowengine.api.workflow.WorkflowTaskCompletion}.
 *
 * <p>A <strong>command</strong> is a decision: schedule an activity, record a
 * version marker, complete the workflow, fail it, start a child workflow, or
 * continue-as-new. The engine compares the commands with the command events
 * already in history, in order. A command that matches the next recorded event
 * advances replay. Commands past the end of the recorded ones extend history and
 * are appended. A command that disagrees with a recorded event is
 * <strong>non-determinism</strong>: the engine fails that workflow task, appends
 * nothing for any of its commands, and schedules a retry. A version marker is a
 * command and does not close the workflow. Workflow code that is replaying
 * history written before the marker existed does not emit one, so the commands
 * that follow, including a child start, stay at the same positions.
 *
 * <p>All types here are immutable JDK records and enums. Spring Kafka serializes
 * them as JSON on {@code workflow.tasks.<queue>} and on
 * {@code workflow.task.results}. Since Phase 15 the task carries an opaque
 * token and may carry only the new events when it is delivered to a sticky
 * queue. The worker prepends its cached prefix before replay, so a
 * {@link com.workflowengine.api.workflow.HistoryEventType#MARKER_RECORDED}
 * event in either part is visible. Phase 18 added
 * {@link com.workflowengine.api.workflow.WorkflowCommandType#RECORD_MARKER}.
 * Phase 19 added child start and continue-as-new the same way. Later command
 * kinds (timers and signals in Phase 17) are added as a new
 * {@link com.workflowengine.api.workflow.WorkflowCommandType} constant, a new
 * attributes record, and a new nullable field on
 * {@link com.workflowengine.api.workflow.WorkflowCommand}.
 */
package com.workflowengine.api.workflow;
