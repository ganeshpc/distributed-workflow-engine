package com.workflowengine.sdk;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Names the activity a stub method schedules.
 *
 * <p>The engine matches this name with {@code ACTIVITY_SCHEDULED}. It is the
 * activity's identity in the execution, so a workflow must use the same name
 * on every replay. An empty {@link #name()} means the Java method name.
 *
 * <p>The annotation has no runtime state beyond that string. A blank explicit
 * name is rejected when the stub is called, as a workflow-task failure.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface ActivityMethod {

    /**
     * Activity name recorded on the schedule command, for example
     * {@code CREATE_ORDER}. Empty means the method's name.
     *
     * @return the activity name, or an empty string to use the method name
     */
    String name() default "";
}
