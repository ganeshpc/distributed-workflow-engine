package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;

/**
 * Entry point workflow code uses to schedule activities.
 *
 * <p>Call {@link #newActivityStub} from the workflow implementation, usually
 * as a field initialized when replay constructs the object. Activity stubs,
 * {@link #executeChild}, and {@link #continueAsNew} are the SDK operations a
 * workflow function calls. Later phases add timers, signals, and queries
 * (Phase 17), a version marker (Phase 18), and cancellation (Phase 23) as more
 * methods here. Timers, signals, queries, versioning, and cancellation are not
 * implemented yet.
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

    /**
     * Starts a child workflow and waits for its result.
     *
     * <p>Records {@code START_CHILD_WORKFLOW} and parks until history has
     * {@code CHILD_WORKFLOW_COMPLETED} or {@code CHILD_WORKFLOW_FAILED} for
     * that child. On the first decision {@code workflowId} may be null and the
     * engine assigns the id. On replay the id is copied from the recorded
     * start event, unless the caller passed one. A passed id must be the same
     * on every replay. Do not call {@code UUID.randomUUID} here.
     *
     * @param workflowType child workflow type; not blank
     * @param inputJson child input JSON text; not blank
     * @param workflowId stable child run id, or null to let the engine assign one
     * @return the child's result JSON, or null when the child completed with no result
     * @throws ChildWorkflowFailure when the child failed or compensated
     * @throws IllegalStateException when called outside workflow replay
     */
    public static String executeChild(String workflowType, String inputJson, String workflowId) {
        ReplaySession session = ReplaySession.current();
        if (session == null) {
            throw new IllegalStateException("child workflow called outside workflow replay");
        }
        String childId = workflowId;
        HistoryEvent recorded = session.history.commandAt(session.commandCount());
        if (workflowId == null
                && recorded != null
                && recorded.eventType() == HistoryEventType.CHILD_WORKFLOW_STARTED
                && recorded.relatedWorkflowId() != null) {
            childId = recorded.relatedWorkflowId().toString();
        }
        session.addCommand(WorkflowCommand.startChild(workflowType, inputJson, childId));
        HistoryView.ChildOutcome outcome = session.awaitChild();
        if (!outcome.succeeded()) {
            throw new ChildWorkflowFailure(childId, outcome.error());
        }
        return outcome.resultJson();
    }

    /**
     * Closes this run and starts a new one with {@code inputJson}.
     *
     * <p>Throws {@link ContinueAsNew}. The method does not return. The new
     * run's history does not include this run's events; only {@code inputJson}
     * crosses the boundary.
     *
     * @param inputJson input JSON of the next run; not blank
     * @throws IllegalArgumentException if {@code inputJson} is null or blank
     * @throws ContinueAsNew always, on a non-blank input; this is the signal the SDK turns into a command
     */
    public static void continueAsNew(String inputJson) {
        if (inputJson == null || inputJson.isBlank()) {
            throw new IllegalArgumentException("continue-as-new input is required");
        }
        throw new ContinueAsNew(inputJson);
    }
}
