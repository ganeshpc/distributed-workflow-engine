package com.workflowengine.support;

import org.junit.jupiter.api.extension.AfterAllCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Fails a test class whose Spring context left project threads running.
 *
 * <p>Registered from the engine test {@code junit-platform.properties} so it
 * runs after Spring has closed a {@code @DirtiesContext} context and before
 * the JVM exits. Production Kafka listener threads are non-daemon: a worker
 * with no web server stays up only while they run. A context that stays
 * cached is closed only by the Spring shutdown hook, after Testcontainers
 * has stopped Kafka. That close blocks in the Kafka client and Surefire
 * kills the fork. The check looks for listener containers, their monitor
 * schedulers, the {@code workflow-} executor, {@code schedule-},
 * {@code visibility-}, {@code shard-lease-}, Hikari, and an embedded Tomcat.
 * {@code workflow-sdk-} is a process-wide daemon pool and is allowed to
 * outlive one class.
 *
 * <p>Not a production type. Runs on the JUnit thread after the class. A hit
 * throws {@link AssertionError} and fails the class. Threads still winding
 * down after {@code close} are polled for a few seconds; a thread that is
 * still alive then is a leak.
 */
public final class NonDaemonThreadGuard implements AfterAllCallback {

    private static final long PATIENCE_NANOS = TimeUnit.SECONDS.toNanos(5);

    /**
     * Creates the extension JUnit loads from the service file.
     */
    public NonDaemonThreadGuard() {
    }

    /**
     * Fails when a project thread is still alive after the class.
     *
     * @param context JUnit class context; unused, the check is process-wide
     * @throws AssertionError when a project thread is still alive after the patience
     */
    @Override
    public void afterAll(ExtensionContext context) {
        assertNone();
    }

    /**
     * Throws when a project thread is still alive.
     *
     * <p>Polls until the patience elapses so a pool {@code shutdown} can finish.
     * The first empty snapshot returns.
     *
     * @throws AssertionError when a project thread is still alive after the patience
     */
    public static void assertNone() {
        long deadline = System.nanoTime() + PATIENCE_NANOS;
        String leaked = snapshot();
        while (!leaked.isEmpty() && System.nanoTime() < deadline) {
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
            leaked = snapshot();
        }
        if (!leaked.isEmpty()) {
            throw new AssertionError("threads outlived the test class:\n" + leaked);
        }
    }

    private static String snapshot() {
        StringBuilder report = new StringBuilder();
        for (Map.Entry<Thread, StackTraceElement[]> entry : Thread.getAllStackTraces().entrySet()) {
            Thread thread = entry.getKey();
            if (thread.getState() == Thread.State.TERMINATED || !isProjectThread(thread.getName())) {
                continue;
            }
            report.append(thread.isDaemon() ? "daemon " : "non-daemon ")
                    .append(thread.getName())
                    .append(" state=").append(thread.getState())
                    .append('\n');
            StackTraceElement[] stack = entry.getValue();
            int lines = Math.min(stack.length, 8);
            for (int i = 0; i < lines; i++) {
                report.append("    at ").append(stack[i]).append('\n');
            }
        }
        return report.toString();
    }

    private static boolean isProjectThread(String name) {
        if (name.startsWith("workflow-sdk-")) {
            return false;
        }
        return name.startsWith("workflow-")
                || name.startsWith("schedule-")
                || name.startsWith("visibility-")
                || name.startsWith("shard-lease-")
                || name.startsWith("kafka-listener-")
                || name.startsWith("org.springframework.kafka.KafkaListenerEndpointContainer")
                || name.startsWith("ThreadPoolTaskScheduler-")
                || name.startsWith("kafka-producer-network-thread")
                || name.startsWith("kafka-coordinator-heartbeat-thread")
                || name.startsWith("kafka-admin-client-thread")
                || name.startsWith("micrometer-kafka-metrics")
                || name.startsWith("HikariPool-")
                || name.startsWith("Catalina-")
                || name.startsWith("http-nio-")
                || name.equals("container-0");
    }
}
