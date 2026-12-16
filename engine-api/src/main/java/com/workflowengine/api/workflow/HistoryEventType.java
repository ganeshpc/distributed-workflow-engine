package com.workflowengine.api.workflow;

/**
 * Kind of one append-only history event for a workflow execution.
 *
 * <p>Since Phase 14 the history is the source of truth for every execution:
 * the engine decides nothing from the projection rows, and a worker replays
 * these events to decide. The name is stored on {@code workflow_event.event_type}
 * and sent to workers inside {@link HistoryEvent}.
 *
 * <p>Three groups exist. Command events ({@link #ACTIVITY_SCHEDULED},
 * {@link #MARKER_RECORDED}, {@link #WORKFLOW_COMPLETED},
 * {@link #WORKFLOW_FAILED}, and since Phase 19
 * {@link #CHILD_WORKFLOW_STARTED} and {@link #WORKFLOW_CONTINUED_AS_NEW}) are
 * written only when the engine accepts a {@link WorkflowCommand};
 * non-determinism checks compare commands against exactly these. A marker
 * is a command and does not close the execution. Workflow-task events record
 * the decision loop itself. External events ({@link #ACTIVITY_COMPLETED},
 * {@link #ACTIVITY_FAILED}, {@link #ACTIVITY_TIMED_OUT}, and since Phase 19
 * {@link #CHILD_WORKFLOW_COMPLETED} and {@link #CHILD_WORKFLOW_FAILED}) record
 * something the workflow did not decide and therefore cause a new workflow task.
 *
 * <p>Immutable and safe to share across threads.
 */
public enum HistoryEventType {

    /**
     * The admit transaction created the execution. Always event 1. The payload
     * is the workflow input JSON.
     */
    WORKFLOW_ADMITTED,

    /**
     * A workflow task was scheduled with the given attempt. History still
     * identifies the task by this event id and the attempt. Phase 15 also
     * binds a random task token to that attempt; the token is matching state,
     * not a field of this event.
     */
    WORKFLOW_TASK_SCHEDULED,

    /**
     * The worker's commands for the referenced workflow task were accepted.
     * Accepted new commands follow this event in the same transaction.
     */
    WORKFLOW_TASK_COMPLETED,

    /**
     * The referenced workflow task failed: a command disagreed with recorded
     * history ({@code NON_DETERMINISTIC}), a new command was invalid
     * ({@code BAD_COMMAND}), the worker's code cannot handle the recorded
     * marker version ({@code UNSUPPORTED_VERSION}), or the worker reported a
     * failure ({@code WORKER_FAILURE}). None of its commands were appended.
     */
    WORKFLOW_TASK_FAILED,

    /**
     * The referenced workflow task did not complete before its deadline. A
     * completion that arrives later for it is discarded.
     */
    WORKFLOW_TASK_TIMED_OUT,

    /**
     * Command event: an activity was scheduled. Carries the activity name and
     * the per-attempt start-to-close timeout from the command.
     */
    ACTIVITY_SCHEDULED,

    /**
     * External event: the scheduled activity returned success. The payload is
     * its output JSON.
     */
    ACTIVITY_COMPLETED,

    /**
     * External event: the scheduled activity returned a failure. The error is
     * the worker's failure text.
     */
    ACTIVITY_FAILED,

    /**
     * External event: the scheduled activity's attempt passed its deadline.
     * The error is {@code TIMED_OUT}. A late result is discarded.
     */
    ACTIVITY_TIMED_OUT,

    /**
     * Command event: the workflow completed. The payload is the result JSON.
     * The execution is closed.
     */
    WORKFLOW_COMPLETED,

    /**
     * Command event: the workflow failed with the given error. The execution
     * is closed. The projection shows {@code COMPENSATED} instead of
     * {@code FAILED} when every compensation activity the execution scheduled
     * completed.
     */
    WORKFLOW_FAILED,

    /**
     * Command event: workflow code recorded a version marker. The change id
     * is {@link HistoryEvent#activityName()} and the chosen version is
     * {@link HistoryEvent#attempt()}. The projection ignores it. It does not
     * close the execution and does not schedule a workflow task by itself.
     */
    MARKER_RECORDED,

    /**
     * Command event: the parent started a child execution. {@code relatedWorkflowId}
     * is the child run id and {@code workflowType} is the child type. The payload
     * is the child input. Written in the same transaction that admits the child.
     */
    CHILD_WORKFLOW_STARTED,

    /**
     * External event: the child execution completed. {@code relatedWorkflowId}
     * is the child lineage id the parent started. The payload is the child's
     * result. A workflow task is scheduled for the parent when none is outstanding.
     */
    CHILD_WORKFLOW_COMPLETED,

    /**
     * External event: the child execution failed or compensated.
     * {@code relatedWorkflowId} is the child lineage id the parent started.
     * The error is the child's failure text. A workflow task is scheduled for
     * the parent when none is outstanding.
     */
    CHILD_WORKFLOW_FAILED,

    /**
     * Command event: this run closed and a new run of the same lineage was
     * admitted in the same transaction. {@code relatedWorkflowId} is the new
     * run id. The payload is the input passed to that run. The projection
     * status is {@code CONTINUED_AS_NEW}.
     */
    WORKFLOW_CONTINUED_AS_NEW
}
