package com.workflowengine.worker.workflow;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Test hook that parks the workflow-task listener before it decides.
 *
 * <p>Used to prove the workflow-task timeout: a decision is held while the
 * engine's clock passes the task deadline, so the engine reschedules the task
 * and later discards the held decision as stale. After {@link #release} every
 * decision passes through until {@link #clear}. Also counts decisions so a test
 * can see that a replay happened.
 *
 * <p>JVM-static, like {@code ActivityBlockHook}; tests must {@link #clear()} in
 * {@code @BeforeEach} and {@code @AfterEach}. {@link #honor} runs on the
 * worker's workflow-task listener thread. Has no effect unless a test installs it.
 */
public final class WorkflowTaskBlockHook {

    private static final AtomicReference<Gate> GATE = new AtomicReference<>();
    private static final AtomicInteger DECISIONS = new AtomicInteger();

    private WorkflowTaskBlockHook() {
    }

    /** Arms the gate: the next decision blocks until {@link #release}. */
    public static void install() {
        install(null);
    }

    /**
     * Arms the gate for one workflow type. Other types decide immediately.
     *
     * @param workflowType type to block, or null to block every type
     */
    public static void install(String workflowType) {
        GATE.set(new Gate(new CountDownLatch(1), new CountDownLatch(1), workflowType));
    }

    /**
     * Waits until a decision has entered {@link #honor}.
     *
     * @param timeout how long the test thread waits
     * @return false on timeout
     * @throws InterruptedException if the test thread is interrupted
     * @throws IllegalStateException if {@link #install} was not called
     */
    public static boolean awaitBlocked(Duration timeout) throws InterruptedException {
        Gate gate = GATE.get();
        if (gate == null) {
            throw new IllegalStateException("no workflow task blocker installed");
        }
        return gate.entered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Lets the blocked decision, and every later one, continue. */
    public static void release() {
        Gate gate = GATE.get();
        if (gate != null) {
            gate.release.countDown();
        }
    }

    /**
     * Number of decisions that entered {@link #honor(String)} since the last {@link #clear}.
     *
     * @return decision count
     */
    public static int decisions() {
        return DECISIONS.get();
    }

    /**
     * Called by the listener before deciding: counts, signals entered, then
     * waits for {@link #release} when a gate is armed for this type.
     *
     * @param workflowType the task's workflow type; a typed gate ignores other types
     */
    public static void honor(String workflowType) {
        DECISIONS.incrementAndGet();
        Gate gate = GATE.get();
        if (gate == null) {
            return;
        }
        if (gate.workflowType != null && !gate.workflowType.equals(workflowType)) {
            return;
        }
        gate.entered.countDown();
        boolean interrupted = false;
        while (true) {
            try {
                gate.release.await();
                break;
            } catch (InterruptedException ex) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Releases and drops the gate and resets the count. Safe when nothing is installed. */
    public static void clear() {
        Gate gate = GATE.getAndSet(null);
        if (gate != null) {
            gate.release.countDown();
        }
        DECISIONS.set(0);
    }

    /**
     * Pair of latches: {@code entered} for the test thread, {@code release} for the listener.
     *
     * @param entered counted down when a matching decision reaches the gate
     * @param release counted down by {@link #release()}
     * @param workflowType type that blocks, or null for every type
     */
    private record Gate(CountDownLatch entered, CountDownLatch release, String workflowType) {
    }
}
