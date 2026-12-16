package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/**
 * Handshake between the caller thread and one workflow thread for a single task.
 *
 * <p>The workflow thread appends a command and {@link #awaitActivity() parks}.
 * The caller thread, which is the Kafka listener or a test, decides from
 * {@link HistoryView} whether to resume the call with a recorded result or to
 * stop the thread. Stopping throws {@link DestroyWorkflowThreadError} so the
 * function unwinds without running further workflow code. A version marker does
 * not park: {@link #versionOf} appends {@code RECORD_MARKER} and returns, or
 * returns {@link Workflow#DEFAULT_VERSION} with no command when the next
 * recorded command is not that marker. A child call parks the same way an
 * activity does. The session is dropped when the task returns. The worker's
 * sticky cache stores history events only, keyed by run id; this session is
 * not retained across tasks, and a new run does not reuse another run's entry.
 *
 * <p>One session belongs to one task. The caller and the workflow thread are
 * the only threads that touch it, and they share {@link #lock}. It is not a
 * process-wide cache. {@link #PARKS} counts parks in this JVM so tests can see
 * that a call blocked instead of returning a result inline.
 */
final class ReplaySession {

    /** How many activity, timer, await, or child-workflow calls have parked since the JVM started. */
    static final AtomicInteger PARKS = new AtomicInteger();

    /**
     * Why the workflow thread is parked. The caller thread reads it under {@link #lock}.
     */
    enum ParkKind {
        /** Waiting for an activity result. */
        ACTIVITY,
        /** Waiting for {@code TIMER_FIRED}. */
        TIMER,
        /** Waiting for a child-workflow result. */
        CHILD,
        /** Waiting for a condition, with no new command. */
        AWAIT
    }

    /**
     * Where one replay is in the handshake. Only the two threads that share
     * {@link #lock} change it. Not a workflow status.
     */
    private enum State {
        /** Workflow code is running or has not parked yet. */
        RUNNING,
        /** An activity call is waiting for the caller to resume or stop it. */
        PARKED,
        /** The caller told the workflow thread to unwind. */
        DESTROY,
        /** The workflow thread has left the task. */
        FINISHED
    }

    /** Guards {@link #state}, {@link #commands}, and {@link #resume}. */
    final Object lock = new Object();

    /** Commands issued so far, in order. Guarded by {@link #lock}. */
    final List<WorkflowCommand> commands = new ArrayList<>();

    /**
     * Version already chosen for a change id in this replay. A second
     * {@code getVersion} returns this and does not append another marker.
     * Guarded by {@link #lock}.
     */
    private final Map<String, Integer> versions = new HashMap<>();

    /** Recorded history for this task. Immutable. */
    final HistoryView history;

    private State state = State.RUNNING;
    private boolean stop;
    private ParkKind parkKind;
    private Object resume;
    private String failure;
    private Throwable failureCause;
    private Object target;
    private Map<String, Method> signalHandlers = Map.of();
    private Map<String, Method> queryHandlers = Map.of();
    private final String queryName;
    private final String queryPayload;
    private String queryResult;
    private String queryFailure;
    private boolean queryAnswered;
    private boolean blocked;
    private int deliveredSignals;
    private int timerSequence;
    private int detachedDepth;

    /**
     * Binds the session to one task's history. Not a query.
     *
     * @param history indexed history; not null
     */
    ReplaySession(HistoryView history) {
        this(history, null, null);
    }

    /**
     * Binds the session to one task, optionally to answer a query after replay.
     *
     * @param history indexed history; not null
     * @param queryName query to run when replay parks or returns; null for a workflow task
     * @param queryPayload JSON payload for the query; may be null
     */
    ReplaySession(HistoryView history, String queryName, String queryPayload) {
        this.history = history;
        this.queryName = queryName;
        this.queryPayload = queryPayload;
    }

    /** Session installed on the workflow thread, or null on any other thread. */
    private static final ThreadLocal<ReplaySession> CURRENT = new ThreadLocal<>();

    /**
     * The session running on this thread.
     *
     * @return the session, or null when this is not a workflow thread inside replay
     */
    static ReplaySession current() {
        return CURRENT.get();
    }

    /**
     * Resolves one {@link Workflow#getVersion} call on the workflow thread.
     *
     * <p>Looks only at the next unconsumed command event. A marker later in
     * history is invisible, so an early call cannot jump to a version that was
     * recorded further down the command list. No clock is read. A timer or a
     * child start at this position means history was written before the marker
     * and the call returns {@link Workflow#DEFAULT_VERSION}.
     *
     * @param changeId change id already validated by {@link Workflow#getVersion}
     * @param minSupported inclusive lower bound
     * @param maxSupported version to record when this call extends history
     * @return the version the workflow must branch on
     * @throws IllegalStateException if called off the workflow thread, or the
     * recorded marker has no version
     * @throws UnsupportedWorkflowVersion if the version is outside the range
     */
    static int versionOf(String changeId, int minSupported, int maxSupported) {
        ReplaySession session = current();
        if (session == null) {
            throw new IllegalStateException("Workflow.getVersion called outside workflow replay");
        }
        return session.version(changeId, minSupported, maxSupported);
    }

    /**
     * Chooses the version for {@code changeId} and, when this position records
     * one, appends the marker command.
     *
     * @param changeId validated change id
     * @param minSupported inclusive lower bound
     * @param maxSupported version recorded on a new decision
     * @return the chosen version
     */
    private int version(String changeId, int minSupported, int maxSupported) {
        rejectControl();
        synchronized (lock) {
            if (stop) {
                throw new DestroyWorkflowThreadError();
            }
            Integer cached = versions.get(changeId);
            if (cached != null) {
                UnsupportedWorkflowVersion.check(changeId, cached, minSupported, maxSupported);
                return cached;
            }
            int chosen;
            HistoryEvent next = history.commandAt(commands.size());
            if (next != null && next.eventType() == HistoryEventType.MARKER_RECORDED
                    && changeId.equals(next.activityName())) {
                if (next.attempt() == null) {
                    throw new IllegalStateException("MARKER_RECORDED " + changeId + " has no version");
                }
                chosen = next.attempt();
                UnsupportedWorkflowVersion.check(changeId, chosen, minSupported, maxSupported);
                commands.add(WorkflowCommand.recordMarker(changeId, chosen));
            } else if (next != null) {
                chosen = Workflow.DEFAULT_VERSION;
                UnsupportedWorkflowVersion.check(changeId, chosen, minSupported, maxSupported);
            } else {
                chosen = maxSupported;
                UnsupportedWorkflowVersion.check(changeId, chosen, minSupported, maxSupported);
                commands.add(WorkflowCommand.recordMarker(changeId, chosen));
            }
            versions.put(changeId, chosen);
            return chosen;
        }
    }

    /**
     * How many commands have been appended. Called on the workflow thread
     * before the next command so a child id can be copied from history.
     *
     * @return the command count
     */
    int commandCount() {
        synchronized (lock) {
            return commands.size();
        }
    }

    /**
     * Installs this session on the workflow thread. Called only there.
     */
    void install() {
        CURRENT.set(this);
    }

    /**
     * Drops the thread-local so a pooled thread cannot see this task again.
     */
    void clear() {
        CURRENT.remove();
    }

    /**
     * Throws {@link CanceledFailure} when cancellation is visible before the next command.
     *
     * <p>Called on the workflow thread before a command is recorded. Inside
     * {@link #runDetached} this does nothing, so cleanup can schedule activities.
     * A stop already requested by the caller unwinds with
     * {@link DestroyWorkflowThreadError} instead.
     */
    void observeCancellation() {
        rejectControl();
        if (detachedDepth > 0) {
            return;
        }
        int index;
        synchronized (lock) {
            if (stop) {
                throw new DestroyWorkflowThreadError();
            }
            index = commands.size();
        }
        if (history.cancelVisible(index)) {
            throw new CanceledFailure();
        }
    }

    /**
     * Whether {@link #observeCancellation} would throw at the next command.
     *
     * <p>Does not change replay position. Called on the workflow thread.
     *
     * @return true when a cancel request is visible before the next command
     */
    boolean cancelRequested() {
        rejectControl();
        if (detachedDepth > 0) {
            return false;
        }
        int index;
        synchronized (lock) {
            index = commands.size();
        }
        return history.cancelVisible(index);
    }

    /**
     * Runs {@code cleanup} without observing cancellation.
     *
     * <p>Called on the workflow thread. Activity and timer calls inside
     * {@code cleanup} do not throw {@link CanceledFailure}. Nested calls add
     * up. The depth is restored when {@code cleanup} returns or throws.
     *
     * @param cleanup deterministic cleanup; not null
     */
    void runDetached(Runnable cleanup) {
        rejectControl();
        detachedDepth++;
        try {
            cleanup.run();
        } finally {
            detachedDepth--;
        }
    }

    /**
     * Records {@code command} unless replay has already been told to stop.
     *
     * @param command command the workflow just issued; not null
     */
    void addCommand(WorkflowCommand command) {
        rejectControl();
        synchronized (lock) {
            if (stop) {
                throw new DestroyWorkflowThreadError();
            }
            commands.add(command);
        }
    }

    /**
     * Parks until the caller resumes this activity or stops the task.
     *
     * <p>Called on the workflow thread with the schedule command already
     * appended. The caller thread must be in {@code drive}.
     *
     * @return the recorded result, when the caller resumed the call
     */
    HistoryView.ActivityOutcome awaitActivity() {
        synchronized (lock) {
            if (stop) {
                throw new DestroyWorkflowThreadError();
            }
            PARKS.incrementAndGet();
            parkKind = ParkKind.ACTIVITY;
            state = State.PARKED;
            lock.notifyAll();
            while (state == State.PARKED) {
                try {
                    lock.wait();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new DestroyWorkflowThreadError();
                }
            }
            if (stop || state == State.DESTROY) {
                throw new DestroyWorkflowThreadError();
            }
            HistoryView.ActivityOutcome outcome = (HistoryView.ActivityOutcome) resume;
            resume = null;
            state = State.RUNNING;
            lock.notifyAll();
            return outcome;
        }
    }

    /**
     * Parks until the caller resumes this child call or stops the task.
     *
     * <p>Same handshake as {@link #awaitActivity()}. The recorded child result
     * is what the caller passes to {@link #resume}.
     *
     * @return the recorded child result, when the caller resumed the call
     */
    HistoryView.ChildOutcome awaitChild() {
        return (HistoryView.ChildOutcome) parkReturning(ParkKind.CHILD);
    }

    /**
     * Appends a closing command and marks the task finished.
     *
     * <p>Does nothing after a stop, so a swallowed
     * {@link DestroyWorkflowThreadError} cannot also complete the workflow.
     *
     * @param command {@code COMPLETE_WORKFLOW} or {@code FAIL_WORKFLOW}; not null
     */
    void addClosing(WorkflowCommand command) {
        synchronized (lock) {
            if (stop) {
                return;
            }
            commands.add(command);
            state = State.FINISHED;
            lock.notifyAll();
        }
    }

    /**
     * Fails the workflow task, drops any commands, and wakes the caller.
     *
     * @param message failure text returned to the worker; not null
     * @param cause exception that caused it; may be null
     */
    void finishFailure(String message, Throwable cause) {
        synchronized (lock) {
            commands.clear();
            failure = message;
            failureCause = cause;
            stop = true;
            state = State.FINISHED;
            lock.notifyAll();
        }
    }

    /**
     * Marks the task finished if the workflow thread is leaving it another way.
     */
    void ensureFinished() {
        synchronized (lock) {
            if (state != State.FINISHED) {
                state = State.FINISHED;
                lock.notifyAll();
            }
        }
    }

    /**
     * Tells the parked workflow thread to unwind, and wakes it.
     *
     * <p>Called on the caller thread while holding {@link #lock}.
     */
    void destroy() {
        stop = true;
        state = State.DESTROY;
        lock.notifyAll();
    }

    /**
     * Resumes the parked call with a recorded result.
     *
     * <p>Called on the caller thread while holding {@link #lock}.
     *
     * @param outcome recorded result; not null
     */
    void resume(Object outcome) {
        resume = outcome;
        state = State.RUNNING;
        lock.notifyAll();
    }

    /**
     * Lets a parked timer call continue. No activity result is attached.
     *
     * <p>Called on the caller thread while holding {@link #lock}.
     */
    void resumeTimer() {
        state = State.RUNNING;
        lock.notifyAll();
    }

    /**
     * Whether the workflow thread has left the task.
     *
     * <p>Caller holds {@link #lock}.
     *
     * @return true after the invocation finished
     */
    boolean finished() {
        return state == State.FINISHED;
    }

    /**
     * Whether the workflow thread is inside a park (activity, timer, or await).
     *
     * <p>Caller holds {@link #lock}.
     *
     * @return true while parked
     */
    boolean parked() {
        return state == State.PARKED;
    }

    /**
     * Why the thread is parked.
     *
     * <p>Caller holds {@link #lock}.
     *
     * @return the kind set when the thread parked
     */
    ParkKind parkKind() {
        return parkKind;
    }

    /**
     * Worker-failure text, or null when the decision produced commands.
     *
     * @return the failure, or null
     */
    String failure() {
        return failure;
    }

    /**
     * Exception behind {@link #failure()}, for the caller-thread log.
     *
     * @return the cause, or null
     */
    Throwable failureCause() {
        return failureCause;
    }

    /**
     * Query the caller asked for, or null when this session is a workflow task.
     *
     * @return query name, or null
     */
    String queryName() {
        return queryName;
    }

    /**
     * Handler return value after {@link #answerQuery()}.
     *
     * @return the result, or null
     */
    String queryResult() {
        return queryResult;
    }

    /**
     * Why the query did not answer, or null on success.
     *
     * @return failure text, or null
     */
    String queryFailure() {
        return queryFailure;
    }

    /**
     * Installs the workflow object and its handlers. Called on the workflow thread.
     *
     * @param implementation workflow instance; not null
     * @param signals signal name to method; not null
     * @param queries query name to method; not null
     */
    void bind(Object implementation, Map<String, Method> signals, Map<String, Method> queries) {
        this.target = implementation;
        this.signalHandlers = signals;
        this.queryHandlers = queries;
    }

    /**
     * Issues {@code START_TIMER} with the next deterministic id and parks until it has fired.
     *
     * <p>Called on the workflow thread. Signals recorded before this timer's command
     * event are delivered first. A new timer (not in history yet) parks and the
     * caller stops the thread.
     *
     * @param durationMillis delay the command carries; zero or positive
     */
    void sleep(long durationMillis) {
        rejectControl();
        int index;
        synchronized (lock) {
            index = commands.size();
        }
        HistoryEvent recorded = history.commandAt(index);
        deliverSignalsBefore(recorded == null ? null : recorded.eventId());
        observeCancellation();
        String timerId = Integer.toString(++timerSequence);
        addCommand(WorkflowCommand.startTimer(timerId, durationMillis));
        awaitPark(ParkKind.TIMER);
    }

    /**
     * Delivers signals visible in this task, then returns when {@code condition} is true.
     *
     * <p>When the condition is still false, parks with no command so the task can
     * complete and wait for a later signal or timer. Called on the workflow thread.
     *
     * @param condition deterministic predicate over workflow fields; not null
     */
    void awaitCondition(BooleanSupplier condition) {
        rejectControl();
        deliverSignalsBefore(null);
        observeCancellation();
        if (condition.getAsBoolean()) {
            return;
        }
        awaitPark(ParkKind.AWAIT);
    }

    /**
     * Runs the named query handler on the workflow thread and marks the session finished.
     *
     * <p>A missing handler, a handler that schedules a command, or a handler exception
     * records a query failure. Does not append a workflow command of its own.
     */
    void answerQuery() {
        if (queryAnswered) {
            return;
        }
        Method method = queryHandlers.get(queryName);
        if (method == null) {
            failQuery("UNKNOWN_QUERY:" + queryName);
            return;
        }
        int before;
        synchronized (lock) {
            before = commands.size();
        }
        blocked = true;
        try {
            Object value = method.getParameterCount() == 0
                    ? method.invoke(target)
                    : method.invoke(target, queryPayload);
            if (value != null && !(value instanceof String)) {
                failQuery("QUERY_MUTATION");
                return;
            }
            synchronized (lock) {
                if (commands.size() != before) {
                    failQuery("QUERY_MUTATION");
                    return;
                }
            }
            succeedQuery((String) value);
        } catch (InvocationTargetException ex) {
            Throwable cause = ex.getCause() == null ? ex : ex.getCause();
            String message = cause.getMessage();
            failQuery(message != null && message.contains("QUERY_MUTATION") ? "QUERY_MUTATION" : "QUERY_FAILED");
        } catch (IllegalAccessException ex) {
            failQuery("QUERY_FAILED");
        } finally {
            blocked = false;
        }
    }

    /**
     * Rejects workflow control from a signal handler or a query.
     *
     * @throws IllegalStateException with message {@code QUERY_MUTATION} when blocked
     */
    private void rejectControl() {
        if (blocked) {
            throw new IllegalStateException("QUERY_MUTATION");
        }
    }

    /**
     * Rejects {@link Workflow} calls from a signal handler or a query.
     *
     * @throws IllegalStateException with message {@code QUERY_MUTATION} when blocked
     */
    void rejectIfBlocked() {
        rejectControl();
    }

    /**
     * Delivers undelivered signals in history order, up to but not including {@code exclusiveEventId}.
     *
     * @param exclusiveEventId boundary event id; null delivers every remaining signal in this task
     */
    private void deliverSignalsBefore(Long exclusiveEventId) {
        List<HistoryView.Signal> due = history.signalsFrom(deliveredSignals, exclusiveEventId);
        deliveredSignals += due.size();
        for (HistoryView.Signal signal : due) {
            invokeSignal(signal);
        }
    }

    /**
     * Invokes the handler for {@code signal}, if the workflow has one.
     *
     * <p>An unknown name is skipped. The event remains in history. The handler
     * must not schedule work.
     *
     * @param signal recorded signal; not null
     */
    private void invokeSignal(HistoryView.Signal signal) {
        Method handler = signal.name() == null ? null : signalHandlers.get(signal.name());
        if (handler == null || target == null) {
            return;
        }
        blocked = true;
        try {
            if (handler.getParameterCount() == 0) {
                handler.invoke(target);
            } else {
                handler.invoke(target, signal.payloadJson());
            }
        } catch (InvocationTargetException ex) {
            Throwable cause = ex.getCause() == null ? ex : ex.getCause();
            if (cause instanceof DestroyWorkflowThreadError error) {
                throw error;
            }
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            throw new IllegalStateException("signal handler failed", cause);
        } catch (IllegalAccessException ex) {
            throw new IllegalStateException("signal handler failed", ex);
        } finally {
            blocked = false;
        }
    }

    /**
     * Parks until the caller resumes or stops the thread.
     *
     * @param kind why this call is waiting
     */
    private void awaitPark(ParkKind kind) {
        parkReturning(kind);
    }

    /**
     * Parks until the caller resumes or stops the thread, and returns the resume value.
     *
     * @param kind why this call is waiting
     * @return the object passed to {@link #resume}, or null for a timer
     */
    private Object parkReturning(ParkKind kind) {
        rejectControl();
        synchronized (lock) {
            if (stop) {
                throw new DestroyWorkflowThreadError();
            }
            PARKS.incrementAndGet();
            parkKind = kind;
            state = State.PARKED;
            lock.notifyAll();
            while (state == State.PARKED) {
                try {
                    lock.wait();
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new DestroyWorkflowThreadError();
                }
            }
            if (stop || state == State.DESTROY) {
                throw new DestroyWorkflowThreadError();
            }
            Object outcome = resume;
            resume = null;
            parkKind = null;
            state = State.RUNNING;
            lock.notifyAll();
            return outcome;
        }
    }

    /**
     * Records a successful query and wakes the caller.
     *
     * @param result handler return value; may be null
     */
    private void succeedQuery(String result) {
        synchronized (lock) {
            queryResult = result;
            queryAnswered = true;
            state = State.FINISHED;
            lock.notifyAll();
        }
    }

    /**
     * Records a failed query and wakes the caller. Commands already issued stay
     * for diagnostics but the engine does not append them for a query.
     *
     * @param message failure text; not null
     */
    private void failQuery(String message) {
        synchronized (lock) {
            queryFailure = message;
            queryAnswered = true;
            state = State.FINISHED;
            lock.notifyAll();
        }
    }
}
