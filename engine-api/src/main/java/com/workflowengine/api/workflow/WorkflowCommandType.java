package com.workflowengine.api.workflow;

/**
 * Kind of one {@link WorkflowCommand}.
 *
 * <p>Each constant has exactly one attributes record on
 * {@link WorkflowCommand} and exactly one command event in
 * {@link HistoryEventType}. A later phase adds a command by adding a constant
 * here, an attributes record, a field on {@link WorkflowCommand}, and its
 * history event. Immutable.
 */
public enum WorkflowCommandType {

    /**
     * Schedule one activity. Recorded as {@link HistoryEventType#ACTIVITY_SCHEDULED}.
     * In Phase 14 an activity name may be scheduled at most once per execution.
     */
    SCHEDULE_ACTIVITY,

    /**
     * Close the execution successfully. Recorded as
     * {@link HistoryEventType#WORKFLOW_COMPLETED}. Must be the last command.
     */
    COMPLETE_WORKFLOW,

    /**
     * Close the execution as failed. Recorded as
     * {@link HistoryEventType#WORKFLOW_FAILED}. Must be the last command.
     */
    FAIL_WORKFLOW,

    /**
     * Record a version marker. Recorded as
     * {@link HistoryEventType#MARKER_RECORDED}. Does not close the execution
     * and does not schedule work. Phase 18 uses it so changed workflow code
     * can take a new branch without rewriting events already stored.
     */
    RECORD_MARKER
}
