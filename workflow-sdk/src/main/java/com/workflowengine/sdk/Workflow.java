package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.MarkerAttributes;
import com.workflowengine.api.workflow.WorkflowCommand;

/**
 * Entry point workflow code uses to schedule work and to read a version.
 *
 * <p>Call {@link #newActivityStub} from the workflow implementation, usually
 * as a field initialized when replay constructs the object. Activity stubs,
 * {@link #executeChild}, {@link #continueAsNew}, {@link #getVersion}, and
 * {@link #patched} are the SDK operations a workflow function calls. A version
 * marker does not park. A child call parks the same way an activity does.
 * Later phases add timers, signals, and queries (Phase 17) and cancellation
 * (Phase 23) as more methods here. They are not implemented yet.
 *
 * <p>There is no clock, random source, or I/O on this type. Workflow code that
 * calls {@code System.currentTimeMillis}, {@code Instant.now}, {@code Random},
 * {@code UUID.randomUUID}, or any external service is non-deterministic and
 * will disagree with history. Do that work inside an activity. Do not call
 * {@code UUID.randomUUID} for a child id: replay copies the id from history.
 *
 * <p>Stateless. Stub creation does not have to run on the workflow thread;
 * using the stub does. A bad interface fails immediately with
 * {@link IllegalArgumentException} instead of scheduling a command.
 */
public final class Workflow {

    /**
     * Version returned when history was recorded before this change id had a
     * marker. It is not written to history. A call that still supports the old
     * branch passes this as {@code minSupported}.
     */
    public static final int DEFAULT_VERSION = -1;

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
     * on every replay. The child is a new run: its history starts empty, and
     * the worker's sticky cache is keyed by that new run id, so it does not
     * reuse this run's cached prefix. A version marker recorded before this
     * call occupies the previous command position and does not change the
     * child id rule.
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
     * crosses the boundary. The new run id is not this run's id, so a sticky
     * cache entry for this run is not the new run's history.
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

    /**
     * Returns the version of {@code changeId} this execution must follow.
     *
     * <p>The result comes only from history or from {@code maxSupported}. The
     * call does not read a clock, configuration, or random source. It has to
     * run on the workflow thread. The marker is one command position. A child
     * start or an activity scheduled after it is the next position, so the
     * two commands coexist in one history.
     *
     * <ul>
     *   <li>No recorded command is left at this position: record
     *   {@code maxSupported} as a {@code RECORD_MARKER} command and return it.
     *   The marker is part of this workflow task's commands. It does not park
     *   the thread.</li>
     *   <li>The next recorded command is a marker for {@code changeId}: return
     *   that version and emit the same command, so positions stay aligned.</li>
     *   <li>The next recorded command is something else, including a child
     *   start: history was written before this call existed. Return
     *   {@link #DEFAULT_VERSION} and emit no command. A marker later in history
     *   is not consulted. Emitting one here would shift every later command
     *   and fail positional matching.</li>
     * </ul>
     *
     * <p>A second call with the same change id in one replay returns the first
     * result and does not emit another marker. A version outside
     * {@code [minSupported, maxSupported]}, including {@link #DEFAULT_VERSION}
     * when the code no longer supports it, throws
     * {@link UnsupportedWorkflowVersion}. That fails the workflow task. The
     * execution stays open.
     *
     * @param changeId stable name of the code change; 1..64 characters, not blank
     * @param minSupported lowest version this code can still run, inclusive
     * @param maxSupported version recorded when this call extends history, inclusive
     * @return the version to branch on
     * @throws IllegalArgumentException if {@code changeId} is blank or longer
     * than 64 characters, or {@code minSupported} is greater than {@code maxSupported}
     * @throws IllegalStateException if called outside workflow replay
     * @throws UnsupportedWorkflowVersion if the chosen version is outside the range
     */
    public static int getVersion(String changeId, int minSupported, int maxSupported) {
        if (minSupported > maxSupported) {
            throw new IllegalArgumentException(
                    "minSupported " + minSupported + " is greater than maxSupported " + maxSupported);
        }
        new MarkerAttributes(changeId, maxSupported);
        return ReplaySession.versionOf(changeId, minSupported, maxSupported);
    }

    /**
     * Whether {@code changeId} was introduced after the history being replayed.
     *
     * <p>Equivalent to {@code getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION}.
     * The first execution records version 1. Replay of older history returns
     * false and records nothing.
     *
     * @param changeId stable name of the code change; 1..64 characters, not blank
     * @return true when the recorded or chosen version is not {@link #DEFAULT_VERSION}
     * @throws IllegalArgumentException if {@code changeId} is blank or too long
     * @throws IllegalStateException if called outside workflow replay
     * @throws UnsupportedWorkflowVersion if the recorded version is outside
     * {@code [DEFAULT_VERSION, 1]}
     */
    public static boolean patched(String changeId) {
        return getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION;
    }
}
