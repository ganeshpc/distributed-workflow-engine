/**
 * Phase 15 names shared by the engine and the worker for task queues.
 *
 * <p><strong>Matching</strong> is the decision of which worker receives a
 * scheduled task. The product is the named queue, the task token, and the split
 * between workflow tasks and activity tasks. Kafka is only the carrier: a topic
 * per queue delivers the task, and the existing result topics carry the
 * completion back. Which task is outstanding, and which worker holds
 * stickiness, is stored in PostgreSQL, not in the broker.
 *
 * <p>All types here are immutable JDK helpers. No Spring, Jackson, or Kafka
 * client types.
 */
package com.workflowengine.api.matching;
