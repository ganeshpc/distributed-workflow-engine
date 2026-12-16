/**
 * Activity port shared by the engine and the worker. The worker implements
 * {@link com.workflowengine.api.activity.Activity}. The engine publishes
 * {@link com.workflowengine.api.activity.ActivityTask} (the context plus a task
 * token and queue) and applies
 * {@link com.workflowengine.api.activity.ActivityCompletion}. Those records
 * are the Kafka values. Phase 23 adds {@link com.workflowengine.api.activity.ActivityHeartbeat}:
 * progress on {@code activity.heartbeats}, keyed by the task token, which the
 * engine stores outside history. {@link com.workflowengine.api.activity.ActivityHeartbeats}
 * is what activity code calls. This jar does not serialize the records; Spring Kafka does.
 */
package com.workflowengine.api.activity;
