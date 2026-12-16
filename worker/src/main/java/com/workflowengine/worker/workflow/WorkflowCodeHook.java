package com.workflowengine.worker.workflow;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Test seam that throws from inside the ORDER workflow function.
 *
 * <p>{@link OrderWorkflowImpl} calls {@link #throwIfArmed} before it schedules
 * anything. When a test has {@link #failWith armed} a message, that call throws
 * {@link IllegalStateException}. The SDK treats it as an unexpected workflow
 * exception: the workflow task fails and the execution stays open. Production
 * leaves the hook disarmed, so the call returns immediately and does not read
 * a clock or do I/O.
 *
 * <p>JVM-static, like {@code ActivityBlockHook}. Tests that arm it must
 * {@link #clear()} in a {@code finally} and in {@code @AfterEach}. The check
 * runs on the workflow-sdk thread.
 */
public final class WorkflowCodeHook {

    private static final AtomicReference<String> MESSAGE = new AtomicReference<>();

    private WorkflowCodeHook() {
    }

    /**
     * Arms the hook. The next workflow function throws until {@link #clear}.
     *
     * @param message exception message workflow code throws; not blank
     */
    public static void failWith(String message) {
        MESSAGE.set(message);
    }

    /**
     * Throws when a test has armed the hook.
     *
     * @throws IllegalStateException if {@link #failWith} was called and not cleared
     */
    public static void throwIfArmed() {
        String message = MESSAGE.get();
        if (message != null) {
            throw new IllegalStateException(message);
        }
    }

    /**
     * Disarms the hook. Safe when it was not armed.
     */
    public static void clear() {
        MESSAGE.set(null);
    }
}
