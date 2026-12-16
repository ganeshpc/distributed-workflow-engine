/**
 * Spring Boot process that owns workflow execution history.
 *
 * <p>Since Phase 14 the engine records each execution as an append-only history
 * in PostgreSQL, schedules workflow tasks, and accepts a worker's commands only
 * when they match or extend that history. It keeps the instance and step rows
 * as a projection for {@code GET} by id. A separate visibility index lists
 * executions and can lag that projection. Appends, and the indexing of those
 * executions, run only on the server that holds the execution's shard.
 * The engine does not own orders, inventory, payments,
 * shipments, or notifications, and it runs no workflow logic and no activity:
 * the worker process replays history to decide and runs the
 * {@link com.workflowengine.api.activity.Activity} stubs.
 *
 * <p>Engine metadata is transactionally consistent. The business saga those
 * activities represent is only eventually consistent with the systems they
 * will one day call.
 */
package com.workflowengine;
