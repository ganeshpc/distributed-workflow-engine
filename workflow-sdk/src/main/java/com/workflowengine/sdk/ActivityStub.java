package com.workflowengine.sdk;

import com.workflowengine.api.workflow.WorkflowCommand;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

/**
 * Proxy that turns an activity-interface call into a schedule command and a park.
 *
 * <p>Built by {@link Workflow#newActivityStub}. The proxy holds the interface
 * and the timeout. Each call reads {@link ReplaySession#current()} so the same
 * stub instance is only meaningful on the workflow thread that is replaying.
 * Arguments are ignored: Phase 16 does not put activity inputs on the command.
 * The real activity runs later in the worker, from the workflow input on the
 * activity task.
 *
 * <p>Immutable. Calling it outside replay throws {@link IllegalStateException}.
 * A recorded failure throws {@link ActivityFailure}. A missing result, or a
 * command history does not contain, unwinds the thread with
 * {@link DestroyWorkflowThreadError}.
 */
final class ActivityStub implements InvocationHandler {

    private final Class<?> activityInterface;
    private final ActivityOptions options;

    private ActivityStub(Class<?> activityInterface, ActivityOptions options) {
        this.activityInterface = activityInterface;
        this.options = options;
    }

    /**
     * Creates a stub for {@code activityInterface}.
     *
     * @param activityInterface interface annotated with {@link ActivityInterface}; not null
     * @param options timeout applied to every call; not null
     * @param <T> activity interface
     * @return the proxy
     * @throws IllegalArgumentException if the type is not an activity interface
     */
    @SuppressWarnings("unchecked")
    static <T> T create(Class<T> activityInterface, ActivityOptions options) {
        if (activityInterface == null || !activityInterface.isInterface()) {
            throw new IllegalArgumentException("activityInterface must be an interface");
        }
        if (activityInterface.getAnnotation(ActivityInterface.class) == null) {
            throw new IllegalArgumentException(activityInterface.getName() + " is missing @ActivityInterface");
        }
        if (options == null) {
            throw new IllegalArgumentException("activity options are required");
        }
        ActivityStub handler = new ActivityStub(activityInterface, options);
        return (T) Proxy.newProxyInstance(activityInterface.getClassLoader(), new Class<?>[] {activityInterface}, handler);
    }

    /**
     * Schedules the activity named by {@code method} and waits for replay.
     *
     * @param proxy the stub
     * @param method method the workflow called
     * @param args ignored activity arguments
     * @return the recorded output JSON, or null for a {@code void} method
     */
    @Override
    public Object invoke(Object proxy, Method method, Object[] args) {
        if (method.getDeclaringClass() == Object.class) {
            return objectMethod(proxy, method, args);
        }
        ReplaySession session = ReplaySession.current();
        if (session == null) {
            throw new IllegalStateException("activity stub called outside workflow replay");
        }
        String name = activityName(method);
        session.observeCancellation();
        Long heartbeat = options.heartbeatTimeout() == null ? null : options.heartbeatTimeout().toMillis();
        session.addCommand(WorkflowCommand.scheduleActivity(
                name, options.startToCloseTimeout().toMillis(), heartbeat, options.retryPolicy()));
        HistoryView.ActivityOutcome outcome = session.awaitActivity();
        if (!outcome.succeeded()) {
            throw new ActivityFailure(name, outcome.error());
        }
        if (method.getReturnType() == void.class) {
            return null;
        }
        if (method.getReturnType() == String.class) {
            return outcome.outputJson();
        }
        throw new IllegalStateException("activity method must return String or void: " + method.getName());
    }

    /**
     * Resolves the activity name from {@link ActivityMethod}, or the method name.
     *
     * @param method activity method
     * @return non-blank activity name
     */
    private static String activityName(Method method) {
        ActivityMethod annotation = method.getAnnotation(ActivityMethod.class);
        String name = annotation == null || annotation.name().isBlank() ? method.getName() : annotation.name();
        if (name.isBlank()) {
            throw new IllegalStateException("activity name is blank");
        }
        return name;
    }

    /**
     * Answers {@link Object} methods without scheduling an activity.
     *
     * @param proxy the stub
     * @param method {@code toString}, {@code hashCode}, or {@code equals}
     * @param args method arguments
     * @return the answer
     */
    private Object objectMethod(Object proxy, Method method, Object[] args) {
        return switch (method.getName()) {
            case "toString" -> "ActivityStub[" + activityInterface.getSimpleName() + "]";
            case "hashCode" -> System.identityHashCode(proxy);
            case "equals" -> proxy == args[0];
            default -> null;
        };
    }
}
