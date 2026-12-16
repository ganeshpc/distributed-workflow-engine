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
 * {@link #TIMER_STARTED}, {@link #WORKFLOW_COMPLETED}, {@link #WORKFLOW_FAILED})
 * are written only when the engine accepts a {@link WorkflowCommand};
 * non-determinism checks compare commands against exactly these. Workflow-task
 * events record the decision loop itself. External events
 * ({@link #ACTIVITY_COMPLETED}, {@link #ACTIVITY_FAILED},
 * {@link #ACTIVITY_TIMED_OUT}, {@link #TIMER_FIRED}, {@link #WORKFLOW_SIGNALED},
 * {@link #WORKFLOW_CANCEL_REQUESTED}) record something the workflow did not
 * decide and therefore cause a new workflow task when none is outstanding.
 * {@link #WORKFLOW_TERMINATED} closes the execution in the same transaction
 * and does not schedule a workflow task. Heartbeats are not events.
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
     * ({@code BAD_COMMAND}), or the worker reported a failure
     * ({@code WORKER_FAILURE}). None of its commands were appended.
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
     * Command event: a durable timer was started. The name is the timer id and
     * the timeout is the duration. The fire time is computed by the engine
     * clock when this event is appended; it is not taken from the worker.
     */
    TIMER_STARTED,

    /**
     * External event: a started timer reached its fire time. References the
     * {@link #TIMER_STARTED} event. Appended at most once per timer. Schedules
     * a workflow task when none is outstanding.
     */
    TIMER_FIRED,

    /**
     * External event: a client signal was accepted. The name is the signal
     * name and the payload is the JSON body. Order in history is the delivery
     * order. Schedules a workflow task when none is outstanding.
     */
    WORKFLOW_SIGNALED,

    /**
     * External event: a client asked the workflow to cancel. The workflow
     * observes it at the next yield and may run cleanup. A second request
     * while this event is already in an open execution appends nothing.
     * Schedules a workflow task when none is outstanding.
     */
    WORKFLOW_CANCEL_REQUESTED,

    /**
     * Command event: the workflow finished as canceled after it had observed
     * {@link #WORKFLOW_CANCEL_REQUESTED}. The execution is closed. The
     * projection status is {@code CANCELED}.
     */
    WORKFLOW_CANCELED,

    /**
     * External event: a client terminated the execution. The projection status
     * is {@code TERMINATED}. Workflow code does not run. No later event is
     * appended for this execution.
     */
    WORKFLOW_TERMINATED
}
