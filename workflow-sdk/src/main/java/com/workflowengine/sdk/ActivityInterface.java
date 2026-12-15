package com.workflowengine.sdk;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks the activity contract a workflow calls through a stub.
 *
 * <p>The interface is not the worker's {@code Activity} implementation. The
 * SDK creates a proxy; the worker process still runs the real activity when
 * the engine publishes an activity task. Method names become activity names
 * unless {@link ActivityMethod} overrides them. Methods return {@code void}
 * or {@link String} (the activity output JSON). Arguments are not sent to the
 * engine in this phase: the activity receives the workflow input from the
 * task, and step input stays null.
 *
 * <p>The proxy is immutable and safe to keep in a workflow field. Calling a
 * method outside replay throws {@link IllegalStateException}, which fails
 * the workflow task when it happens on the workflow thread.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface ActivityInterface {
}
