package com.workflowengine.sdk;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a method the SDK calls to answer a query after replaying history.
 *
 * <p>The method returns {@code String} or void (reported as null). It may take
 * no arguments, or one {@code String} that is the query JSON payload. It must
 * not call {@link Workflow}: a timer, an activity, or {@link Workflow#await}
 * from a query is rejected and nothing is appended. The method sees the
 * fields the workflow function set before it parked or returned. It must not
 * change those fields in a way that would change a later command; the SDK
 * rejects a query that issues a command.
 *
 * <p>The annotation has no runtime state. Query execution does not append
 * history.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.METHOD)
public @interface QueryMethod {

    /**
     * Query name clients post. Empty means the method name.
     *
     * @return the name, or empty
     */
    String name() default "";
}
