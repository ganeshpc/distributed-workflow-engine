/**
 * The engine side of the Phase 14 decision loop, with Phase 15 task tokens
 * and queue routing: append history, accept or reject worker decisions, and
 * publish tasks on the queue's Kafka topic.
 *
 * <p>A <strong>workflow task</strong> asks a worker to replay the history and
 * return commands. An <strong>activity task</strong> asks a worker to run one
 * activity attempt. {@link com.workflowengine.runtime.WorkflowExecutor} owns
 * every transaction that appends history; {@link
 * com.workflowengine.runtime.CommandMatcher} decides whether commands match or
 * extend history (a mismatch is non-determinism and fails the workflow task
 * without appending any command). A version marker is a command in that same
 * completion and does not change the projection. A child start is another
 * command position and does not close the parent. {@code UNSUPPORTED_VERSION}
 * fails the task and leaves the execution open.
 *
 * <p><strong>Commit-before-publish</strong> means each unit of work is its own
 * committed transaction, and tasks are published only after it commits. No
 * engine transaction waits for a worker, and no activity runs in the engine.
 *
 * <p>A <strong>leftover</strong> is a committed task that may not have reached a
 * worker. {@link com.workflowengine.runtime.RecoveryScanner} reads history and
 * republishes the outstanding workflow task, and republishes a due
 * {@code RUNNING} activity at the same attempt. {@link
 * com.workflowengine.runtime.TimeoutPoller} times out a due activity attempt
 * ({@code TIMED_OUT}) and a due workflow task (rescheduled with the next
 * attempt). {@code FAILED}, {@code COMPLETED}, {@code COMPENSATED}, and
 * {@code CONTINUED_AS_NEW} stay terminal. Phase 19 admits a child run or the
 * next continue-as-new run in the same transaction as the parent's command.
 */
package com.workflowengine.runtime;
