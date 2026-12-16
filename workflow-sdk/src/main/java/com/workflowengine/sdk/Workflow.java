package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.MarkerAttributes;
import com.workflowengine.api.workflow.WorkflowCommand;

import java.time.Duration;
import java.util.function.BooleanSupplier;

/**
 * Entry point workflow code uses to schedule work, wait, and read a version.
 *
 * <p>Call {@link #newActivityStub} from the workflow implementation, usually
 * as a field initialized when replay constructs the object. {@link #sleep}
 * records {@code START_TIMER} and parks until history contains
 * {@code TIMER_FIRED}. {@link #await} parks with no command until the
 * condition is true. Signal handlers ({@link SignalMethod}) and query
 * handlers ({@link QueryMethod}) are methods on the workflow class; this type
 * does not register them. {@link #getVersion} and {@link #patched} record a
 * version marker and do not park. {@link #executeChild} parks the same way an
 * activity does. {@link #continueAsNew} closes this run. The new run's history
 * starts empty: pending timers are dropped by the engine and are not copied,
 * and signals already recorded on this run stay on this run. Phase 23 throws
 * {@link CanceledFailure} at an activity, a sleep, an await, or a child wait
 * when history contains {@code WORKFLOW_CANCEL_REQUESTED} before the next
 * command. {@link #runDetached} is the cleanup scope that does not throw it.
 * A running child is abandoned: the cancel is not written on the child.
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

    /**
     * Version returned when history was recorded before this change id had a
     * marker. It is not written to history. A call that still supports the old
     * branch passes this as {@code minSupported}.
     */
    public static final int DEFAULT_VERSION = -1;

    private Workflow() {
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
     * reuse this run's cached prefix. A version marker or a timer recorded
     * before this call occupies the previous command position and does not
     * change the child id rule. A query against this run while the child is
     * still running replays up to this park and answers without appending.
     * Cancellation is observed before a new child is started, and again when
     * this call would park on a child whose result is not in history yet.
     * That second case closes this run and leaves the child running: parent
     * close policy is abandon, and the child history gains no cancel event.
     *
     * @param workflowType child workflow type; not blank
     * @param inputJson child input JSON text; not blank
     * @param workflowId stable child run id, or null to let the engine assign one
     * @return the child's result JSON, or null when the child completed with no result
     * @throws ChildWorkflowFailure when the child failed or compensated
     * @throws IllegalStateException when called outside workflow replay, or from
     * a signal handler or a query
     */
    public static String executeChild(String workflowType, String inputJson, String workflowId) {
        ReplaySession session = session();
        session.observeCancellation();
        String childId = workflowId;
        HistoryEvent recorded = session.history.commandAt(session.commandCount());
        if (workflowId == null
                && recorded != null
                && recorded.eventType() == HistoryEventType.CHILD_WORKFLOW_STARTED
                && recorded.relatedWorkflowId() != null) {
            childId = recorded.relatedWorkflowId().toString();
        }
        session.addCommand(WorkflowCommand.startChild(workflowType, inputJson, childId));
        if (session.history.childOutcome(childId) == null && session.cancelRequested()) {
            throw new CanceledFailure();
        }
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
     * crosses the boundary. Pending timers are not carried: the engine deletes
     * unfired {@code workflow_timer} rows and does not append {@code TIMER_FIRED}
     * for them. Signals already in this run's history stay here and are not
     * copied. A signal sent to this run after it is {@code CONTINUED_AS_NEW}
     * is rejected. The new run id is not this run's id, so a sticky cache entry
     * for this run is not the new run's history.
     *
     * @param inputJson input JSON of the next run; not blank
     * @throws IllegalArgumentException if {@code inputJson} is null or blank
     * @throws IllegalStateException if called from a signal handler or a query
     * @throws ContinueAsNew always, on a non-blank input; this is the signal the SDK turns into a command
     */
    public static void continueAsNew(String inputJson) {
        if (inputJson == null || inputJson.isBlank()) {
            throw new IllegalArgumentException("continue-as-new input is required");
        }
        ReplaySession session = ReplaySession.current();
        if (session != null) {
            session.rejectIfBlocked();
        }
        throw new ContinueAsNew(inputJson);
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

    /**
     * Returns the version of {@code changeId} this execution must follow.
     *
     * <p>The result comes only from history or from {@code maxSupported}. The
     * call does not read a clock, configuration, or random source. It has to
     * run on the workflow thread. The marker is one command position. A timer,
     * a child start, or an activity scheduled after it is the next position,
     * so those commands coexist in one history.
     *
     * <ul>
     *   <li>No recorded command is left at this position: record
     *   {@code maxSupported} as a {@code RECORD_MARKER} command and return it.
     *   The marker is part of this workflow task's commands. It does not park
     *   the thread.</li>
     *   <li>The next recorded command is a marker for {@code changeId}: return
     *   that version and emit the same command, so positions stay aligned.</li>
     *   <li>The next recorded command is something else, including a timer or a
     *   child start: history was written before this call existed. Return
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
     * @throws IllegalStateException if called outside workflow replay, or from a
     * signal handler or a query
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
