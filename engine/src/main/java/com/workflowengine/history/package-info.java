/**
 * Append-only execution history and the projection derived from it.
 *
 * <p>Phase 13 introduced {@code workflow_event}. Since Phase 14 it is the
 * <strong>source of truth</strong> for every execution: workers decide by
 * replaying it, and the engine accepts a decision only when it matches or
 * extends it. {@code workflow_instance} and {@code workflow_step} are the
 * <strong>projection</strong>: {@link com.workflowengine.history.WorkflowProjection}
 * updates them from each event in the same transaction
 * {@link com.workflowengine.history.WorkflowHistory#append} writes it, so a
 * committed {@code GET} never disagrees with committed history. That transaction
 * also enqueues one visibility task. The visibility row is a list index, not
 * this projection, and it may lag. The instance row
 * also carries per-execution mutable state (next event id, outstanding workflow
 * task) that the projection maintains the same way. Phase 21 stamps the
 * appending server on {@code workflow_event.owner_id}; that column is not
 * replayed.
 */
package com.workflowengine.history;
