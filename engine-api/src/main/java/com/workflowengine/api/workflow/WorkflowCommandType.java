package com.workflowengine.api.workflow;

/**
 * Kind of one {@link WorkflowCommand}.
 *
 * <p>Each constant has exactly one attributes record on
 * {@link WorkflowCommand} and exactly one command event in
 * {@link HistoryEventType}. A later phase adds a command by adding a constant
 * here, an attributes record, a field on {@link WorkflowCommand}, and its
 * history event. Phase 17 adds a durable timer. Phase 18 adds a version
 * marker. Phase 19 adds child start and continue-as-new. Phase 23 adds
 * cancel. Signals, timer firings, a cancel request, and a terminate are
 * external events, not commands. Immutable.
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
     * Record a version marker. Recorded as
     * {@link HistoryEventType#MARKER_RECORDED}. Does not close the execution
     * and does not schedule work. Phase 18 uses it so changed workflow code
     * can take a new branch without rewriting events already stored.
     */
    RECORD_MARKER,

    /**
     * Start a child execution and wait for it. Recorded as
     * {@link HistoryEventType#CHILD_WORKFLOW_STARTED}. The child's result is
     * a later external event, not a command.
     */
    START_CHILD_WORKFLOW,

    /**
     * Close this run and start a fresh one with the passed input. Recorded as
     * {@link HistoryEventType#WORKFLOW_CONTINUED_AS_NEW}. Must be the last command.
     * Pending timers on this run are dropped. The new run's history starts empty.
     */
    CONTINUE_AS_NEW,

    /**
     * Close the execution as canceled. Recorded as
     * {@link HistoryEventType#WORKFLOW_CANCELED}. Must be the last command.
     * Phase 23. The workflow sends this after it has observed
     * {@link HistoryEventType#WORKFLOW_CANCEL_REQUESTED}.
     */
    CANCEL_WORKFLOW
}
