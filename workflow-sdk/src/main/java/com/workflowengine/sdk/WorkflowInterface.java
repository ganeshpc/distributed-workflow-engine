package com.workflowengine.sdk;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a workflow contract the SDK can replay.
 *
 * <p>The worker supplies an implementation class. The SDK looks for one
 * {@link WorkflowMethod} on the interfaces that carry this annotation, or on
 * the implementation itself. The engine never sees this type; it only sees
 * commands. Not a Spring stereotype.
 *
 * <p>The annotation has no state. It is safe to share across threads.
 * A missing {@link WorkflowMethod} fails that workflow task; it does not
 * close the execution.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface WorkflowInterface {
}
