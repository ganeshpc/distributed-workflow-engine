package com.workflowengine.sdk;

import com.workflowengine.api.workflow.WorkflowCommand;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Handshake between the caller thread and one workflow thread for a single task.
 *
 * <p>The workflow thread appends a command and {@link #awaitActivity() parks}.
 * The caller thread, which is the Kafka listener or a test, decides from
 * {@link HistoryView} whether to resume the call with a recorded result or to
 * stop the thread. Stopping throws {@link DestroyWorkflowThreadError} so the
 * function unwinds without running further workflow code. The session is
 * dropped when the task returns. Phase 15 can retain one; this phase does not.
 *
 * <p>One session belongs to one task. The caller and the workflow thread are
 * the only threads that touch it, and they share {@link #lock}. It is not a
 * process-wide cache. {@link #PARKS} counts parks in this JVM so tests can see
 * that a call blocked instead of returning a result inline.
 */
final class ReplaySession {

    /** How many activity calls have parked since the JVM started. */
    static final AtomicInteger PARKS = new AtomicInteger();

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

    /** Recorded history for this task. Immutable. */
    final HistoryView history;

    private State state = State.RUNNING;
    private boolean stop;
    private Object resume;
    private String failure;
    private Throwable failureCause;

    /**
     * Binds the session to one task's history.
     *
     * @param history indexed history; not null
     */
    ReplaySession(HistoryView history) {
        this.history = history;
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
     * Records {@code command} unless replay has already been told to stop.
     *
     * @param command command the workflow just issued; not null
     */
    void addCommand(WorkflowCommand command) {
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
        return (HistoryView.ActivityOutcome) park();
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
        return (HistoryView.ChildOutcome) park();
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
     * Parks until the caller resumes or stops the task.
     *
     * @return the object passed to {@link #resume}
     */
    private Object park() {
        synchronized (lock) {
            if (stop) {
                throw new DestroyWorkflowThreadError();
            }
            PARKS.incrementAndGet();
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
            state = State.RUNNING;
            lock.notifyAll();
            return outcome;
        }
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
     * @param outcome recorded activity or child result; not null
     */
    void resume(Object outcome) {
        resume = outcome;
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
     * Whether the workflow thread is inside an activity call.
     *
     * <p>Caller holds {@link #lock}.
     *
     * @return true while parked
     */
    boolean parked() {
        return state == State.PARKED;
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
}
