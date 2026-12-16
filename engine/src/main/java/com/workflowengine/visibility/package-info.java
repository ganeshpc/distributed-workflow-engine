/**
 * Phase 20 visibility: a list index fed from history, separate from both the
 * history and the projection {@code GET} reads.
 *
 * <p>Each append transaction enqueues one {@code visibility_task} row
 * ({@link com.workflowengine.visibility.VisibilityTaskWriter}) carrying the
 * execution's type, status, start time, close time, task queue, and parent id
 * after that transaction. {@code CONTINUED_AS_NEW}, {@code CANCELED}, and
 * {@code TERMINATED} are terminal and carry a close time. A child run and
 * a timer-only or signal-only run are indexed the same way as {@code ORDER}.
 * {@link com.workflowengine.visibility.VisibilityIndexer} drains the queue on
 * its own {@code visibility-} thread and upserts {@code workflow_visibility}.
 * The row may lag the projection. A point read of {@code GET /api/v1/workflows/{id}}
 * does not wait for it and does not read this store.
 *
 * <p>The queue has no high-water mark, so a task that commits later than one
 * inserted after it is still applied. An upsert whose {@code event_id} is not
 * newer is a no-op: redelivery does not duplicate the row, and an older status
 * does not overwrite a newer one. Indexer failures are logged with
 * {@code workflowId} and retried; they never roll back workflow execution.
 * The idempotency key and input/output payloads are not stored or returned.
 *
 * <p>Phase 21 stores the execution's shard on the task. The indexer drains
 * only shards this process holds, after the append transaction has fenced
 * that shard. A second server leaves those rows for the owner.
 */
package com.workflowengine.visibility;
