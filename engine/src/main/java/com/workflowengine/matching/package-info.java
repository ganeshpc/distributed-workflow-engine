/**
 * Phase 15 matching state in PostgreSQL: outstanding task tokens and sticky
 * assignment.
 *
 * <p><strong>Matching</strong> chooses the queue a scheduled task is published
 * to. {@link com.workflowengine.matching.TaskAttempts} writes that state in the
 * same transaction that schedules the task, and reads it when the task is
 * published. A <strong>task token</strong> is a random id stored on
 * {@code task_attempt}. It is not derived from the workflow id. A completion
 * names the token; an unknown, stale, or reused token appends nothing.
 * <strong>Stickiness</strong> is a {@code workflow_sticky} row: after a worker
 * completes a workflow task and names its sticky queue, the next workflow task
 * for that execution is published to that queue with only the new history
 * events. If that delivery is not accepted before the schedule-to-start
 * deadline, the same attempt is published to the normal queue with the full
 * history. Neither choice appends a history event.
 *
 * <p>Phase 23 adds {@link com.workflowengine.matching.ActivityRetries}: the
 * heartbeat time, the last heartbeat details, and the durable retry schedule
 * for one scheduled activity. Those rows are not history events. A retry that
 * is still waiting survives a restart. Kafka is the carrier only. This package
 * does not publish. It does not reference the worker module. Callers in
 * {@code runtime} and {@code application} invoke it inside their own transaction.
 */
package com.workflowengine.matching;
