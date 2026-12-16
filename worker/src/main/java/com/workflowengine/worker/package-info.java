/**
 * Out-of-process worker. One JVM decides ORDER workflow tasks and runs all ORDER
 * activity stubs.
 *
 * <p>Kafka is transport. This process does not own workflow history or rows.
 * Workflow decisions live in {@code com.workflowengine.worker.workflow} and are
 * pure replays of history. Phase 15 subscribes this process to the Kafka
 * topics for the task queues it serves, and keeps a bounded sticky history
 * cache. A hot execution is delivered with only the new events; the workflow
 * function still replays the cached prefix plus those events, including a
 * version marker in either part. Phase 6 stores a
 * finished activity attempt in this
 * process's own database, keyed by {@code (workflowId, stepName, attempt)}. A
 * redelivery publishes that result and does not execute again. The stubs still
 * return canned JSON. Listener threads are non-daemon, so this process stays up
 * with no web server, and they stop when the Spring context stops. Phase 22 connects Flyway as {@code worker_migrator} and
 * the process as {@code worker_runtime} (DML only) when those env vars are set.
 */
package com.workflowengine.worker;
