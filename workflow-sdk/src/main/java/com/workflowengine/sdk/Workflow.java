package com.workflowengine.sdk;

/**
 * Entry point workflow code uses to schedule activities.
 *
 * <p>Call {@link #newActivityStub} from the workflow implementation, usually
 * as a field initialized when replay constructs the object. The stub's methods
 * are the only SDK operations a workflow function should call in this phase.
 * Later phases add timers, signals, and queries (Phase 17), a version marker
 * (Phase 18), child workflows and continue-as-new (Phase 19), and cancellation
 * (Phase 23) as more methods here, each recording a command and parking the
 * same way an activity stub does. They are not implemented yet.
 *
 * <p>There is no clock, random source, or I/O on this type. Workflow code that
 * calls {@code System.currentTimeMillis}, {@code Instant.now}, {@code Random},
 * {@code UUID.randomUUID}, or any external service is non-deterministic and
 * will disagree with history. Do that work inside an activity.
 *
 * <p>Stateless. Stub creation does not have to run on the workflow thread;
 * using the stub does. A bad interface fails immediately with
 * {@link IllegalArgumentException} instead of scheduling a command.
 */
public final class Workflow {

    private Workflow() {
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
