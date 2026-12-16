package com.workflowengine.sdk;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/**
 * Entry point workflow code uses to schedule activities, timers, and waits.
 *
 * <p>Call {@link #newActivityStub} from the workflow implementation, usually
 * as a field initialized when replay constructs the object. {@link #sleep}
 * records {@code START_TIMER} and parks until history contains
 * {@code TIMER_FIRED}. {@link #await} parks with no command until the
 * condition is true. Signal handlers ({@link SignalMethod}) and query
 * handlers ({@link QueryMethod}) are methods on the workflow class; this type
 * does not register them. Phase 23 throws {@link CanceledFailure} at a yield
 * when history contains {@code WORKFLOW_CANCEL_REQUESTED} before the next
 * command. {@link #runDetached} is the cleanup scope that does not throw it.
 * A version marker (Phase 18) and child workflows (Phase 19) are not here yet.
 *
 * <p>There is no clock, random source, or I/O on this type. {@link #sleep}
 * sends a duration, not a fire time. The engine clock computes the fire time
 * when it appends the event. Workflow code that calls
 * {@code System.currentTimeMillis}, {@code Instant.now}, {@code Random},
 * {@code UUID.randomUUID}, or any external service is non-deterministic.
 * Do that work inside an activity. A signal handler and a query handler must
 * not call this type.
 *
 * <p>Stateless. Stub creation does not have to run on the workflow thread;
 * using the stub, {@link #sleep}, and {@link #await} does. A bad interface
 * fails immediately with {@link IllegalArgumentException}.
 */
public final class Workflow {

    private Workflow() {
    }

    /**
     * Parks until a durable timer of {@code duration} has fired.
     *
     * <p>The timer id is the count of timers this replay has started, starting
     * at {@code "1"}. The same code path produces the same id. The engine
     * stores the fire time; this method does not read a clock.
     *
     * @param duration how long the timer runs; not null, zero or positive
     * @throws IllegalArgumentException if {@code duration} is null or negative
     * @throws IllegalStateException if called outside replay, or from a signal
     * handler or a query
     */
    public static void sleep(Duration duration) {
        if (duration == null || duration.isNegative()) {
            throw new IllegalArgumentException("sleep duration must be zero or positive");
        }
        session().sleep(duration.toMillis());
    }

    /**
     * Returns when {@code condition} is true after signals in this task have
     * been delivered to {@link SignalMethod} handlers.
     *
     * <p>The condition must be deterministic. When it is false, the workflow
     * task ends with the commands issued so far and no extra command. A later
     * task, scheduled because a signal or a timer arrived, replays from the
     * start and evaluates the condition again.
     *
     * @param condition predicate over workflow fields; not null
     * @throws IllegalArgumentException if {@code condition} is null
     * @throws IllegalStateException if called outside replay, or from a signal
     * handler or a query
     */
    public static void await(BooleanSupplier condition) {
        if (condition == null) {
            throw new IllegalArgumentException("condition is required");
        }
        session().awaitCondition(condition);
    }

    /**
     * Whether {@code WORKFLOW_CANCEL_REQUESTED} is visible before the next command.
     *
     * <p>False while replaying a command that was recorded before the request,
     * and false inside {@link #runDetached}. Workflow code that branches on
     * this must do so at the same yield on every replay.
     *
     * @return true when cancellation should be observed now
     * @throws IllegalStateException if called outside replay, or from a signal
     * handler or a query
     */
    public static boolean isCancelRequested() {
        return session().cancelRequested();
    }

    /**
     * Runs {@code cleanup} without throwing {@link CanceledFailure}.
     *
     * <p>Compensation after a cancel belongs here. Activity calls inside
     * {@code cleanup} schedule normally. The runnable must be deterministic.
     *
     * @param cleanup cleanup; not null
     * @throws IllegalArgumentException if {@code cleanup} is null
     * @throws IllegalStateException if called outside replay, or from a signal
     * handler or a query
     */
    public static void runDetached(Runnable cleanup) {
        if (cleanup == null) {
            throw new IllegalArgumentException("cleanup is required");
        }
        session().runDetached(cleanup);
    }

    /**
     * The session on this workflow thread.
     *
     * @return the session
     * @throws IllegalStateException if this is not a workflow thread inside replay
     */
    private static ReplaySession session() {
        ReplaySession session = ReplaySession.current();
        if (session == null) {
            throw new IllegalStateException("workflow called outside replay");
        }
        return session;
    }

    /**
     * Creates an activity stub.
     *
     * <p>Each call schedules {@code SCHEDULE_ACTIVITY} with
     * {@code options}' timeout and parks the workflow thread until replay
     * has that activity's result. The result's output JSON is the return
     * value. A recorded failure throws {@link ActivityFailure}.
     *
     * @param activityInterface interface annotated with {@link ActivityInterface}
     * @param options timeout for every method on the stub; not null
     * @param <T> activity interface
     * @return a proxy; never null
     * @throws IllegalArgumentException if {@code activityInterface} is not an
     * activity interface or {@code options} is null
     */
    public static <T> T newActivityStub(Class<T> activityInterface, ActivityOptions options) {
        return ActivityStub.create(activityInterface, options);
    }
}
