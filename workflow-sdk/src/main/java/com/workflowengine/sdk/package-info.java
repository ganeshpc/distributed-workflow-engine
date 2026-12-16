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
 * <p>An {@link com.workflowengine.sdk.ActivityFailure}, a
 * {@link com.workflowengine.sdk.WorkflowFailure}, or an uncaught
 * {@link com.workflowengine.sdk.ChildWorkflowFailure} is workflow control flow
 * and closes the execution. {@link com.workflowengine.sdk.ContinueAsNew}
 * closes the run and starts another. Any other exception fails the workflow
 * task ({@code WORKER_FAILURE}) and does not close the execution. The workflow
 * thread is one of a bounded pool
 * ({@link com.workflowengine.sdk.WorkflowRuntime#MAX_WORKFLOW_THREADS}) and is
 * released when the task returns. There is no sticky cache in this phase;
 * Phase 15 may keep a hot thread across tasks. Phase 19 adds child workflows
 * and continue-as-new through {@link com.workflowengine.sdk.Workflow}: a child
 * call parks the same way an activity does, and continue-as-new throws
 * {@link com.workflowengine.sdk.ContinueAsNew}. Timers, signals, queries
 * (Phase 17), versioning (Phase 18), and cancellation or activity retry
 * (Phase 23) are not in this package yet. New commands should enter through
 * {@link com.workflowengine.sdk.Workflow} the same way activity stubs do.
 */
package com.workflowengine.sdk;
