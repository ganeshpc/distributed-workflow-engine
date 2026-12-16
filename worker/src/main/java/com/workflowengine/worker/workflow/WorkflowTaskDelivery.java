package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowTask;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Test-visible record of workflow tasks this process received from Kafka.
 *
 * <p>The listener calls {@link #observe} for every task. Recording is off
 * unless a test turns it on, so production keeps no list. JVM-static, like
 * {@link WorkflowTaskBlockHook}; tests clear it in {@code @BeforeEach} and
 * {@code @AfterEach}. The topic is the delivery target the broker used.
 * The task's token is on the record; tests must not log it.
 */
public final class WorkflowTaskDelivery {

    private static final CopyOnWriteArrayList<Delivery> SEEN = new CopyOnWriteArrayList<>();
    private static volatile boolean recording;

    private WorkflowTaskDelivery() {
    }

    /**
     * One delivered workflow task.
     *
     * @param topic Kafka topic the record arrived on
     * @param task the task, including queue, token, and history
     */
    public record Delivery(String topic, WorkflowTask task) {
    }

    /**
     * Starts or stops recording and drops what was recorded.
     *
     * @param on true to record subsequent deliveries
     */
    public static void record(boolean on) {
        recording = on;
        SEEN.clear();
    }

    /**
     * Records {@code task} when recording is on.
     *
     * @param topic Kafka topic
     * @param task delivered task
     */
    public static void observe(String topic, WorkflowTask task) {
        if (recording) {
            SEEN.add(new Delivery(topic, task));
        }
    }

    /**
     * Deliveries since {@link #record} was last called.
     *
     * @return a snapshot; never null
     */
    public static List<Delivery> seen() {
        return List.copyOf(SEEN);
    }

    /** Stops recording and drops the list. */
    public static void clear() {
        record(false);
    }
}
