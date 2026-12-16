package com.workflowengine.api.matching;

import java.util.regex.Pattern;

/**
 * Names of the task queues the {@code ORDER} workflow uses, and the rule for
 * turning a queue name into a Kafka topic.
 *
 * <p>A <strong>task queue</strong> is a named stream of tasks of one kind.
 * Workflow tasks and activity tasks are different queues even when a human
 * might call both "the order queue". {@code ORDER} starts on
 * {@link #ORDER_WORKFLOWS}. Its activities are scheduled on
 * {@link #ORDER_ACTIVITIES}. A <strong>sticky queue</strong> is a workflow
 * task queue that belongs to one worker process; the engine sends that
 * execution's next workflow task there until the sticky schedule-to-start
 * timeout.
 *
 * <p>Kafka delivery is one topic per (kind, queue): the configured prefix plus
 * the queue name. The default prefixes are {@code workflow.tasks.} and
 * {@code activity.tasks.}, so the ORDER workflow topic is
 * {@code workflow.tasks.order-workflows} and the activity topic is
 * {@code activity.tasks.order-activities}. Queue names are restricted to
 * letters, digits, {@code .}, {@code _}, and {@code -}, starting with a letter
 * or digit, at most {@link #MAX_LENGTH} characters, so they are legal topic
 * suffixes.
 *
 * <p>Stateless and thread-safe. No I/O.
 */
public final class TaskQueueNames {

    /** Longest allowed queue name. */
    public static final int MAX_LENGTH = 128;

    /** Workflow task queue {@code ORDER} is started on. */
    public static final String ORDER_WORKFLOWS = "order-workflows";

    /** Activity task queue {@code ORDER} activities are scheduled on. */
    public static final String ORDER_ACTIVITIES = "order-activities";

    /**
     * Workflow task queue for the {@code TIMER_SIGNAL} test type. The engine
     * admits that type only on the {@code test} profile.
     */
    public static final String TIMER_SIGNAL_WORKFLOWS = "timer-signal-workflows";

    /** Activity queue named by {@code TIMER_SIGNAL}. That function schedules no activities. */
    public static final String TIMER_SIGNAL_ACTIVITIES = "timer-signal-activities";

    private static final Pattern NAME =
            Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0," + (MAX_LENGTH - 1) + "}");

    private TaskQueueNames() {
    }

    /**
     * Whether {@code name} can be a task queue name.
     *
     * @param name candidate; may be null
     * @return false for null, empty, too long, or a disallowed character
     */
    public static boolean isValid(String name) {
        return name != null && NAME.matcher(name).matches();
    }

    /**
     * Kafka topic for one queue.
     *
     * @param prefix topic prefix, including the trailing separator; not null
     * @param queue validated queue name; not null
     * @return {@code prefix + queue}
     * @throws IllegalArgumentException if either argument is null
     */
    public static String topic(String prefix, String queue) {
        if (prefix == null || queue == null) {
            throw new IllegalArgumentException("topic prefix and queue are required");
        }
        return prefix + queue;
    }
}
