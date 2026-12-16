package com.workflowengine.worker.activity;

import com.workflowengine.api.activity.ActivityContext;
import com.workflowengine.api.activity.ActivityHeartbeats;
import com.workflowengine.api.activity.ActivityResult;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Test controls for the {@code PROBE} activity.
 *
 * <p>Phase 23. The activity is not a stub of the ORDER saga. Tests arm a plan,
 * and {@link ProbeActivity} asks this type what to return. JVM-static, so a
 * test must {@link #clear()} before and after. Not used in production: the
 * activity bean exists only on the {@code test} profile.
 *
 * <p>Heartbeats go through {@link ActivityHeartbeats} on the listener thread.
 * Blocking plans park that thread until {@link #release}. Failure handling is
 * the caller's timeout on {@link #awaitEntered}.
 */
public final class ActivityProbe {

    /** Error type that retry policies can list as non-retryable. */
    public static final String NON_RETRYABLE = "NON_RETRYABLE";

    /** Error type of a failure the server may retry. */
    public static final String TRANSIENT = "TRANSIENT";

    private static final ConcurrentHashMap<Integer, String> DETAILS = new ConcurrentHashMap<>();
    private static final AtomicInteger INVOCATIONS = new AtomicInteger();
    private static volatile Plan plan = Plan.SUCCEED;
    private static volatile int failuresLeft;
    private static volatile boolean cancelSeen;
    private static volatile CountDownLatch entered = new CountDownLatch(1);
    private static volatile CountDownLatch release = new CountDownLatch(1);
    private static volatile CountDownLatch finished = new CountDownLatch(1);

    private ActivityProbe() {
    }

    /** What {@code PROBE} should do on the next calls. */
    public enum Plan {
        /** Return success. */
        SUCCEED,
        /** Fail {@code failuresLeft} times with {@link #TRANSIENT}, then succeed. */
        FAIL_TIMES,
        /** Fail once with {@link #NON_RETRYABLE}. */
        NON_RETRYABLE,
        /** Heartbeat once, then block until {@link ActivityProbe#release()}. */
        HEARTBEAT_BLOCK,
        /** Block until release, then heartbeat and remember the cancellation flag. */
        HEARTBEAT_CANCEL
    }

    /**
     * Fails the next {@code times} calls, heartbeating {@code tick} first.
     *
     * @param times how many failures remain; zero means the next call succeeds
     */
    public static void failTimes(int times) {
        plan = Plan.FAIL_TIMES;
        failuresLeft = times;
    }

    /** The next call fails with {@link #NON_RETRYABLE} and is not retried when the policy lists it. */
    public static void nonRetryable() {
        plan = Plan.NON_RETRYABLE;
    }

    /** The next call heartbeats once and blocks. */
    public static void heartbeatThenBlock() {
        arm(Plan.HEARTBEAT_BLOCK);
    }

    /** The next call blocks, then heartbeats. */
    public static void heartbeatForCancel() {
        arm(Plan.HEARTBEAT_CANCEL);
    }

    /**
     * Waits until the blocked plan has parked.
     *
     * @param timeout how long the test thread waits
     * @return false on timeout
     * @throws InterruptedException if the test thread is interrupted
     */
    public static boolean awaitEntered(Duration timeout) throws InterruptedException {
        return entered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Lets a blocked plan finish. */
    public static void release() {
        release.countDown();
    }

    /**
     * Waits until the blocked plan has returned from {@code execute}.
     *
     * @param timeout how long the test thread waits
     * @return false on timeout
     * @throws InterruptedException if the test thread is interrupted
     */
    public static boolean awaitFinished(Duration timeout) throws InterruptedException {
        return finished.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * How many times {@code PROBE} has run since {@link #clear()}.
     *
     * @return the count
     */
    public static int invocations() {
        return INVOCATIONS.get();
    }

    /**
     * Heartbeat details the given attempt observed on its task.
     *
     * @param attempt attempt number from the task
     * @return details, or null when that attempt has not run or had none
     */
    public static String detailsSeen(int attempt) {
        return DETAILS.get(attempt);
    }

    /**
     * Whether the cancel plan's heartbeat reported cancellation.
     *
     * @return the flag from the last {@link Plan#HEARTBEAT_CANCEL} call
     */
    public static boolean cancelSeen() {
        return cancelSeen;
    }

    /** Drops the plan and unblocks a parked call. */
    public static void clear() {
        plan = Plan.SUCCEED;
        failuresLeft = 0;
        cancelSeen = false;
        INVOCATIONS.set(0);
        DETAILS.clear();
        release.countDown();
        entered = new CountDownLatch(1);
        release = new CountDownLatch(1);
        finished = new CountDownLatch(1);
    }

    /**
     * Runs the armed plan.
     *
     * @param context task input; not null
     * @return the activity result
     */
    static ActivityResult execute(ActivityContext context) {
        INVOCATIONS.incrementAndGet();
        if (context.heartbeatDetails() != null) {
            DETAILS.put(context.attempt(), context.heartbeatDetails());
        }
        Plan current = plan;
        return switch (current) {
            case FAIL_TIMES -> failTimes();
            case NON_RETRYABLE -> new ActivityResult(false, null, "stop", NON_RETRYABLE);
            case HEARTBEAT_BLOCK -> blockAfterHeartbeat();
            case HEARTBEAT_CANCEL -> blockThenHeartbeat();
            case SUCCEED -> new ActivityResult(true, "\"ok\"", null);
        };
    }

    private static void arm(Plan next) {
        entered = new CountDownLatch(1);
        release = new CountDownLatch(1);
        finished = new CountDownLatch(1);
        plan = next;
    }

    private static ActivityResult failTimes() {
        ActivityHeartbeats.heartbeat("tick");
        if (failuresLeft > 0) {
            failuresLeft--;
            return new ActivityResult(false, null, "again", TRANSIENT);
        }
        return new ActivityResult(true, "\"ok\"", null);
    }

    private static ActivityResult blockAfterHeartbeat() {
        ActivityHeartbeats.heartbeat("once");
        entered.countDown();
        awaitRelease();
        finished.countDown();
        return new ActivityResult(true, "\"late\"", null);
    }

    private static ActivityResult blockThenHeartbeat() {
        entered.countDown();
        awaitRelease();
        cancelSeen = ActivityHeartbeats.heartbeat("after");
        finished.countDown();
        return new ActivityResult(true, "\"saw\"", null);
    }

    private static void awaitRelease() {
        boolean interrupted = false;
        while (true) {
            try {
                release.await();
                break;
            } catch (InterruptedException ex) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
