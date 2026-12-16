package com.workflowengine.sdk;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks the single entry point replay invokes on every workflow task.
 *
 * <p>The method takes no arguments, or one {@link String} that receives the
 * workflow input JSON. It returns {@code void} or {@link String}. A
 * {@code String} return becomes {@code COMPLETE_WORKFLOW} with that text as
 * the result JSON. {@code void} completes with a null result. Throwing
 * {@link WorkflowFailure} fails the execution. Throwing
 * {@link ActivityFailure} uncaught does the same with the activity's error.
 * Any other exception fails the workflow task and leaves the execution open.
 *
 * <p>The method runs on a {@code workflow-sdk-} thread, never on the Kafka
 * listener thread. It must be deterministic: the same history must take the
 * same path. Exactly one method on a workflow class may carry this annotation.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface WorkflowMethod {
}
