package com.workflowengine.sdk;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowCommandType;
import com.workflowengine.api.workflow.WorkflowTask;
import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Runs a workflow function off the caller thread and resumes it from history.
 *
 * <p>Each {@link #decide} borrows one thread from a fixed pool of
 * {@link #MAX_WORKFLOW_THREADS} daemon threads named {@code workflow-sdk-N}.
 * The caller (the Kafka listener, or a test) drives the handshake in
 * {@link ReplaySession}: when the function parks on an activity, this thread
 * either resumes it with the recorded result or stops it. The borrowed thread
 * is back in the pool before {@link #decide} returns, unless the function
 * ignores interruption and never parks again.
 *
 * <p>shortcut: a workflow that spins without parking and ignores interrupt
 * keeps one pool thread until it returns. The pool size is the bound.
 * A sticky worker caches history, not this thread: every task joins, and
 * the caller passes the cached prefix plus the new events.
 *
 * <p>The caller thread may read {@link System#nanoTime()} to enforce
 * {@link #REPLAY_DEADLINE}. The workflow thread does not. A deadline or an
 * unexpected exception becomes a worker failure: no commands, execution not
 * closed. A command that is new or that disagrees with history is returned
 * in the command list so the engine can record {@code NON_DETERMINISTIC}.
 */
@Slf4j
final class ReplayDriver {

    /** Maximum workflow threads alive in this process. */
    static final int MAX_WORKFLOW_THREADS = 8;

    /** How long one replay may run before it fails the workflow task. */
    static final long REPLAY_DEADLINE_MS = 60_000L;

    /** Threads currently inside a workflow function. */
    static final AtomicInteger BUSY = new AtomicInteger();

    /** Platform threads the pool has created. Never more than {@link #MAX_WORKFLOW_THREADS}. */
    static final AtomicInteger CREATED = new AtomicInteger();

    /** Prefix of every workflow thread name. */
    static final String THREAD_PREFIX = "workflow-sdk-";

    private static final ExecutorService POOL = Executors.newFixedThreadPool(MAX_WORKFLOW_THREADS, runnable -> {
        Thread thread = new Thread(runnable, THREAD_PREFIX + CREATED.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });

    private ReplayDriver() {
    }

    /**
     * Replays {@code task} through a new instance of {@code workflowClass}.
     *
     * @param workflowClass workflow implementation; not an interface
     * @param task task whose history is replayed; not null
     * @return the commands, or a worker failure with an empty command list
     * @throws IllegalStateException if called on a workflow thread, or if this
     * thread is interrupted while waiting
     */
    static WorkflowRuntime.Decision decide(Class<?> workflowClass, WorkflowTask task) {
        if (Thread.currentThread().getName().startsWith(THREAD_PREFIX)) {
            throw new IllegalStateException("workflow replay must not run on a workflow thread");
        }
        Objects.requireNonNull(workflowClass, "workflowClass");
        Objects.requireNonNull(task, "task");
        if (workflowClass.isInterface()) {
            throw new IllegalArgumentException("workflow implementation class is required");
        }
        ReplaySession session = new ReplaySession(HistoryView.of(task.history()));
        Future<?> future = POOL.submit(() -> {
            BUSY.incrementAndGet();
            try {
                new WorkflowInvocation(session, workflowClass, task).run();
            } finally {
                BUSY.decrementAndGet();
            }
        });
        try {
            drive(session, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(REPLAY_DEADLINE_MS));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            session.finishFailure("interrupted", ex);
            throw new IllegalStateException("interrupted during workflow replay", ex);
        } finally {
            join(future);
        }
        synchronized (session.lock) {
            if (session.failure() != null) {
                log.warn("workflow replay failed workflowId={} type={} failure={}",
                        task.workflowId(), task.workflowType(), session.failure(), session.failureCause());
                return new WorkflowRuntime.Decision(List.of(), session.failure());
            }
            return new WorkflowRuntime.Decision(List.copyOf(session.commands), null);
        }
    }

    /**
     * Resumes parked activity calls until the function finishes or must stop.
     *
     * @param session handshake; the workflow thread is already submitted
     * @param deadlineNanos {@link System#nanoTime()} deadline on this caller thread
     * @throws InterruptedException if the caller is interrupted
     */
    private static void drive(ReplaySession session, long deadlineNanos) throws InterruptedException {
        synchronized (session.lock) {
            while (true) {
                while (!session.finished() && !session.parked()) {
                    long waitMs = millisLeft(deadlineNanos);
                    if (waitMs <= 0) {
                        session.finishFailure("replay deadline exceeded", null);
                        return;
                    }
                    try {
                        session.lock.wait(waitMs);
                    } catch (InterruptedException ex) {
                        session.finishFailure("interrupted", ex);
                        throw ex;
                    }
                }
                if (session.finished()) {
                    return;
                }
                int index = session.commands.size() - 1;
                WorkflowCommand command = session.commands.get(index);
                HistoryEvent recorded = session.history.commandAt(index);
                if (recorded == null || !session.history.matches(recorded, command) || !resumable(session, command)) {
                    session.destroy();
                    waitUntilFinished(session, deadlineNanos);
                    return;
                }
                session.resume(recordedResult(session, command));
            }
        }
    }

    /**
     * Whether history already holds the result of a parked activity or child call.
     *
     * @param session handshake; caller holds its lock
     * @param command the command the workflow just parked on
     * @return true when replay can resume the call
     */
    private static boolean resumable(ReplaySession session, WorkflowCommand command) {
        if (command.type() == WorkflowCommandType.SCHEDULE_ACTIVITY) {
            return session.history.outcome(command.scheduleActivity().activityName()) != null;
        }
        if (command.type() == WorkflowCommandType.START_CHILD_WORKFLOW) {
            return session.history.childOutcome(command.startChild().workflowId()) != null;
        }
        return false;
    }

    /**
     * The recorded result for a parked command that {@link #resumable} accepted.
     *
     * @param session handshake
     * @param command parked command
     * @return an activity or child outcome
     */
    private static Object recordedResult(ReplaySession session, WorkflowCommand command) {
        if (command.type() == WorkflowCommandType.START_CHILD_WORKFLOW) {
            return session.history.childOutcome(command.startChild().workflowId());
        }
        return session.history.outcome(command.scheduleActivity().activityName());
    }

    /**
     * Waits until the workflow thread leaves the task after {@link ReplaySession#destroy}.
     *
     * @param session handshake; caller holds {@link ReplaySession#lock}
     * @param deadlineNanos caller-thread deadline
     * @throws InterruptedException if the caller is interrupted
     */
    private static void waitUntilFinished(ReplaySession session, long deadlineNanos) throws InterruptedException {
        while (!session.finished()) {
            long waitMs = millisLeft(deadlineNanos);
            if (waitMs <= 0) {
                session.finishFailure("replay deadline exceeded", null);
                return;
            }
            session.lock.wait(waitMs);
        }
    }

    /**
     * Milliseconds until {@code deadlineNanos}, or {@code 0} when it has passed.
     * Never returns a value that would make {@link Object#wait(long)} wait forever.
     *
     * @param deadlineNanos caller-thread deadline from {@link System#nanoTime()}
     * @return a positive wait, or zero when the deadline has passed
     */
    private static long millisLeft(long deadlineNanos) {
        long nanos = deadlineNanos - System.nanoTime();
        if (nanos <= 0) {
            return 0;
        }
        long millis = nanos / 1_000_000L;
        return Math.max(millis, 1);
    }

    /**
     * Waits for the workflow thread to leave the pool task.
     *
     * @param future the submitted invocation
     */
    private static void join(Future<?> future) {
        try {
            future.get(5, TimeUnit.SECONDS);
        } catch (TimeoutException ex) {
            future.cancel(true);
            log.warn("workflow thread did not stop after replay");
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            future.cancel(true);
        } catch (ExecutionException ex) {
            log.warn("workflow thread failed", ex.getCause());
        }
    }
}
