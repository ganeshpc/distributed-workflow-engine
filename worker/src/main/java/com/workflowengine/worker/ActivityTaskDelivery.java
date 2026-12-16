package com.workflowengine.worker;

import com.workflowengine.api.activity.ActivityTask;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Test-visible record of activity tasks this process received from Kafka.
 *
 * <p>Same role as {@code WorkflowTaskDelivery} for activity queues. Recording
 * is off unless a test turns it on. JVM-static; tests clear it around each
 * test. The topic is the delivery target. Do not log the task token.
 */
public final class ActivityTaskDelivery {

    private static final CopyOnWriteArrayList<Delivery> SEEN = new CopyOnWriteArrayList<>();
    private static volatile boolean recording;

    private ActivityTaskDelivery() {
    }

    /**
     * One delivered activity task.
     *
     * @param topic Kafka topic the record arrived on
     * @param task the task, including queue and token
     */
    public record Delivery(String topic, ActivityTask task) {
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
    public static void observe(String topic, ActivityTask task) {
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
