package com.workflowengine.api.workflow;

/**
 * Kind of one {@link WorkflowCommand}.
 *
 * <p>Each constant has exactly one attributes record on
 * {@link WorkflowCommand} and exactly one command event in
 * {@link HistoryEventType}. A later phase adds a command by adding a constant
 * here, an attributes record, a field on {@link WorkflowCommand}, and its
 * history event. Signals and timer firings are external events, not commands.
 * Immutable.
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
     * Start a durable timer. Recorded as {@link HistoryEventType#TIMER_STARTED}.
     * The engine assigns the fire time. A timer id may be started at most once
     * per execution.
     */
    START_TIMER,

    /**
     * Close the execution as canceled. Recorded as
     * {@link HistoryEventType#WORKFLOW_CANCELED}. Must be the last command.
     * Phase 23. The workflow sends this after it has observed
     * {@link HistoryEventType#WORKFLOW_CANCEL_REQUESTED}.
     */
    CANCEL_WORKFLOW
}
