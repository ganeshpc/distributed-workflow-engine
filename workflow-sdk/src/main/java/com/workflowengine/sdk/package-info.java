/**
 * Deterministic Java workflow SDK (Phase 16).
 *
 * <p>A <strong>workflow function</strong> is ordinary Java that the worker
 * re-executes from the beginning on every workflow task. It schedules work by
 * calling an <strong>activity stub</strong> from {@link com.workflowengine.sdk.Workflow}.
 * The stub does not run the activity. It records a
 * {@link com.workflowengine.api.workflow.WorkflowCommand#scheduleActivity}
 * command and parks the workflow thread until replay can answer.
 *
 * <p><strong>Replay</strong> feeds recorded history back into that function.
 * A result already in history (success, failure, or timeout) resumes the parked
 * call: success returns the output JSON, failure throws
 * {@link com.workflowengine.sdk.ActivityFailure}. The first call whose result
 * is not in history yet is the new command. The thread is stopped there, and
 * the task returns every command issued from the start. The engine compares
 * that list with history. The function must not read a clock, generate random
 * values, or do I/O; activities are the only place those belong.
 * {@link com.workflowengine.sdk.WorkflowReplayer} checks a recorded history
 * against a workflow class and fails with {@code NON_DETERMINISTIC} when the
 * commands disagree.
 *
 * <p>An {@link com.workflowengine.sdk.ActivityFailure} or a
 * {@link com.workflowengine.sdk.WorkflowFailure} is workflow control flow.
 * Any other exception fails the workflow task ({@code WORKER_FAILURE}) and
 * does not close the execution. The workflow thread is one of a bounded pool
 * ({@link com.workflowengine.sdk.WorkflowRuntime#MAX_WORKFLOW_THREADS}) and is
 * released when the task returns. This package does not cache a parked
 * thread. The worker's sticky cache stores history only and passes the
 * cached prefix plus the new events into each task; replay still starts
 * from the first event of that list. Phase 17 adds
 * {@link com.workflowengine.sdk.Workflow#sleep}, {@link com.workflowengine.sdk.Workflow#await},
 * {@link com.workflowengine.sdk.SignalMethod}, and {@link com.workflowengine.sdk.QueryMethod}.
 * Sleep records a timer command and parks until {@code TIMER_FIRED}. Await parks
 * with no command. A query runs the handler after replay and must not call
 * {@link com.workflowengine.sdk.Workflow}. Phase 18 adds
 * {@link com.workflowengine.sdk.Workflow#getVersion}: it records a marker when
 * the call extends history and returns {@link com.workflowengine.sdk.Workflow#DEFAULT_VERSION}
 * with no command when the next recorded command is not that marker. Phase 19
 * adds {@link com.workflowengine.sdk.Workflow#executeChild}, which parks like an
 * activity, and {@link com.workflowengine.sdk.Workflow#continueAsNew}. The new
 * run starts with an empty history on the sticky path keyed by that run id.
 * Pending timers are not copied. A query of a parent parked on a child answers
 * from that replay and appends nothing. The SDK runs on the Phase 15 sticky
 * worker path: every task still starts the function from the first event of
 * the cached prefix plus the new events, so a marker, a timer, a signal, a
 * child event, or a cancel request in either part stays at its position.
 * Phase 23 throws {@link com.workflowengine.sdk.CanceledFailure} when
 * {@code WORKFLOW_CANCEL_REQUESTED} is visible before the next command.
 * {@code Workflow.runDetached} schedules cleanup without that exception.
 * Heartbeats and retry policies travel on the activity command and are applied
 * by the engine using the activity task token. A cancel while a parent is
 * parked on a running child closes the parent and abandons the child.
 */
package com.workflowengine.sdk;
