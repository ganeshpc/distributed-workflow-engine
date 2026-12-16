/**
 * Spring Boot process that owns workflow execution history.
 *
 * <p>Since Phase 14 the engine records each execution as an append-only history
 * in PostgreSQL, schedules workflow tasks, and accepts a worker's commands only
 * when they match or extend that history. Since Phase 15 a completion must
 * echo the task token, and a workflow task may arrive on a sticky queue with
 * only the new events. Since Phase 16 the worker's replay is a Java workflow
 * function. Since Phase 18 a version marker is a command in that completion;
 * a sticky task still carries it, in the new events or in the cached prefix.
 * Since Phase 19 a child or a continued run is a new execution on the same
 * queues and on the parent's shard. Its history starts empty, and stickiness
 * is not copied from the run that started it. The engine keeps the instance
 * and step rows as a projection for {@code GET} by id. A separate visibility
 * index lists executions, including those runs, and can lag that projection.
 * Appends, token minting, sticky fallback, timer fires, cancel, terminate,
 * heartbeat recording, activity-retry promotion, and the indexing of those
 * executions run only on the server that holds the execution's stored shard.
 * A query may run on any server and appends nothing. The engine does
 * not own orders, inventory, payments,
 * shipments, or notifications, and it runs no workflow logic and no activity:
 * the worker process replays history to decide and runs the
 * {@link com.workflowengine.api.activity.Activity} stubs.
 *
 * <p>Engine metadata is transactionally consistent. The business saga those
 * activities represent is only eventually consistent with the systems they
 * will one day call.
 */
package com.workflowengine;
