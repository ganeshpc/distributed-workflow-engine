package com.workflowengine.worker;

import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.containers.wait.strategy.WaitAllStrategy;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The worker has no web server. Non-daemon Kafka listener threads are what
 * keep the process up after {@link WorkerApplication#main} returns.
 *
 * <p>Starts the context with {@link SpringApplication#run}, the same call
 * {@code main} makes, against Testcontainers Kafka and Postgres. The packaged
 * {@code application.yml} sets {@code spring.main.web-application-type} to
 * {@code none}. Daemon listener threads let the JVM exit and the shutdown
 * hook stop the consumers. This test closes the context before the broker so
 * the test JVM itself can exit.
 */
class WorkerProcessStaysUpTest {

    /**
     * Listener container threads are non-daemon while the context is running.
     */
    @Test
    void listenerThreadsAreNonDaemonSoTheProcessStaysUp() {
        KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.1");
        PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16")
                .waitingFor(new WaitAllStrategy()
                        .withStrategy(Wait.forLogMessage(
                                ".*database system is ready to accept connections.*\\s", 2))
                        .withStrategy(Wait.forListeningPort())
                        .withStartupTimeout(Duration.ofSeconds(60)));
        kafka.start();
        postgres.start();
        ConfigurableApplicationContext context = SpringApplication.run(
                WorkerApplication.class,
                "--spring.kafka.bootstrap-servers=" + kafka.getBootstrapServers(),
                "--spring.datasource.url=" + postgres.getJdbcUrl(),
                "--spring.datasource.username=" + postgres.getUsername(),
                "--spring.datasource.password=" + postgres.getPassword());
        try {
            assertThat(context.getEnvironment().getProperty("spring.main.web-application-type"))
                    .isEqualTo("none");
            List<Thread> listeners = listenerThreads();
            assertThat(listeners)
                    .as("non-daemon listener threads keep a web-less worker alive")
                    .isNotEmpty()
                    .allSatisfy(thread -> assertThat(thread.isDaemon())
                            .as(thread.getName())
                            .isFalse());
        } finally {
            context.close();
            kafka.close();
            postgres.close();
        }
    }

    /**
     * Threads inside the listener poll loop, whatever their name.
     *
     * @return live listener threads, possibly empty if none have started
     */
    private static List<Thread> listenerThreads() {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        List<Thread> listeners = List.of();
        while (listeners.isEmpty() && System.nanoTime() < deadline) {
            listeners = Thread.getAllStackTraces().entrySet().stream()
                    .filter(entry -> isListenerLoop(entry.getKey(), entry.getValue()))
                    .map(Map.Entry::getKey)
                    .toList();
            if (listeners.isEmpty()) {
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(50));
            }
        }
        return listeners;
    }

    /**
     * A thread is the listener loop when it is inside {@code ListenerConsumer.run}
     * or still carries the container's thread name.
     *
     * @param thread candidate; skipped when already terminated
     * @param stack its stack from {@link Thread#getAllStackTraces()}
     * @return whether this is a Kafka listener poll thread
     */
    private static boolean isListenerLoop(Thread thread, StackTraceElement[] stack) {
        if (thread.getState() == Thread.State.TERMINATED) {
            return false;
        }
        for (StackTraceElement frame : stack) {
            if (frame.getClassName().contains("KafkaMessageListenerContainer$ListenerConsumer")
                    && "run".equals(frame.getMethodName())) {
                return true;
            }
        }
        return thread.getName().contains("KafkaListenerEndpointContainer");
    }
}
