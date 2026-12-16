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
 * without appending any command).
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
 * attempt). {@link com.workflowengine.runtime.TimerPoller} is a different
 * pass: it fires durable timers from {@code workflow_timer}.
 * {@code FAILED}, {@code COMPLETED}, and {@code COMPENSATED} stay terminal.
 * A query waits on {@link com.workflowengine.runtime.QueryDispatcher} and
 * appends nothing.
 */
package com.workflowengine.runtime;
