package com.workflowengine.sdk;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a method the SDK calls when a {@code WORKFLOW_SIGNALED} event is
 * delivered during replay.
 *
 * <p>The method takes no arguments, or one {@code String} that is the signal's
 * JSON payload. It must not call {@link Workflow} (no timers, activities, or
 * {@link Workflow#await}). Those calls fail the workflow task. The handler
 * runs on the workflow thread at a deterministic yield point, in history
 * order, and only for signals whose event id is before the command the
 * workflow is about to issue (or all signals still in the task, when the
 * workflow is waiting with no new command).
 *
 * <p>The annotation has no runtime state.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface SignalMethod {

    /**
     * Signal name clients post. Empty means the method name.
     *
     * @return the name, or empty
     */
    String name() default "";
}
