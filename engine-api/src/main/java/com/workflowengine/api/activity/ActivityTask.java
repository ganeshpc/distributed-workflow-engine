package com.workflowengine.api.activity;

/**
 * An activity task delivered to a worker on that activity's task queue.
 *
 * <p>Since Phase 15 this is the Kafka value on
 * {@code activity.tasks.<queue>}, not a bare {@link ActivityContext}. The
 * context is still what {@link Activity#execute} sees. {@code taskToken} is
 * the opaque id of this outstanding attempt; the completion must send it
 * back. {@code taskQueue} is the queue the record was published to, which is
 * also the topic suffix. A worker treats the token as opaque. The engine
 * stores it and rejects a completion whose token is unknown, stale, or reused.
 *
 * <p>The Phase 6 idempotency key remains
 * {@code (workflowId, stepName, attempt)} from {@code context}. Immutable.
 *
 * @param taskToken unguessable token for this attempt; not blank
 * @param taskQueue activity task queue the record was published to; not blank
 * @param context identity and input passed to {@link Activity#execute}; never null
 */
public record ActivityTask(String taskToken, String taskQueue, ActivityContext context) {
}
