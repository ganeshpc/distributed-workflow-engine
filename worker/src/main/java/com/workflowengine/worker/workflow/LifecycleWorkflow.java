package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.RetryPolicy;
import com.workflowengine.sdk.ActivityInterface;
import com.workflowengine.sdk.ActivityMethod;
import com.workflowengine.sdk.ActivityOptions;
import com.workflowengine.sdk.Workflow;
import com.workflowengine.sdk.WorkflowMethod;

import java.time.Duration;
import java.util.List;

/**
 * Test workflow for heartbeats and activity retry.
 *
 * <p>Not the ORDER saga. The decider is registered only on the {@code test}
 * profile. The input JSON selects the schedule options. The activity's
 * behavior is {@link com.workflowengine.worker.activity.ActivityProbe}, which
 * is not part of replay. This class does not read a clock.
 */
public class LifecycleWorkflow {

    /** Workflow type. */
    public static final String TYPE = "LIFECYCLE";

    /** Workflow task queue. */
    public static final String TASK_QUEUE = "lifecycle-workflows";

    /** Activity task queue. */
    public static final String ACTIVITY_QUEUE = "lifecycle-activities";

    /** Start-to-close timeout. Longer than {@link #HEARTBEAT} so a heartbeat miss wins. */
    public static final Duration START_TO_CLOSE = Duration.ofHours(5);

    /** Heartbeat timeout used by {@code heartbeat-timeout} mode. */
    public static final Duration HEARTBEAT = Duration.ofHours(1);

    /** Initial retry delay. Tests move the engine clock by multiples of this. */
    public static final long INITIAL_MILLIS = 60_000L;

    /** Backoff coefficient. The delay doubles after each failure. */
    public static final double BACKOFF = 2.0d;

    /** Cap on one retry delay. */
    public static final long MAX_INTERVAL_MILLIS = 240_000L;

    private final ProbeActivities retrying = Workflow.newActivityStub(ProbeActivities.class, retryingOptions());
    private final ProbeActivities once = Workflow.newActivityStub(ProbeActivities.class, ActivityOptions.startToClose(START_TO_CLOSE));
    private final ProbeActivities heartbeat = Workflow.newActivityStub(ProbeActivities.class, heartbeatOptions());
    private final ProbeActivities capped = Workflow.newActivityStub(ProbeActivities.class, cappedOptions());

    /**
     * Schedules {@code PROBE} with the options selected by {@code input}.
     *
     * @param input workflow input JSON
     * @return the activity output
     */
    @WorkflowMethod
    public String run(String input) {
        if (input != null && input.contains("\"sleep\"")) {
            Workflow.sleep(Duration.ofHours(1));
            return "slept";
        }
        if (input != null && input.contains("\"heartbeat-timeout\"")) {
            return heartbeat.probe();
        }
        if (input != null && input.contains("\"heartbeat-cancel\"")) {
            return once.probe();
        }
        if (input != null && input.contains("\"max-attempts\"")) {
            return capped.probe();
        }
        return retrying.probe();
    }

    private static ActivityOptions retryingOptions() {
        return new ActivityOptions(START_TO_CLOSE, null, new RetryPolicy(
                INITIAL_MILLIS, BACKOFF, MAX_INTERVAL_MILLIS, 5, List.of(ActivityProbeName.NON_RETRYABLE)));
    }

    private static ActivityOptions cappedOptions() {
        return new ActivityOptions(START_TO_CLOSE, null, new RetryPolicy(
                INITIAL_MILLIS, BACKOFF, MAX_INTERVAL_MILLIS, 2, List.of()));
    }

    private static ActivityOptions heartbeatOptions() {
        return new ActivityOptions(START_TO_CLOSE, HEARTBEAT, null);
    }

    /**
     * Activity the lifecycle workflow schedules. One method, name {@code PROBE}.
     */
    @ActivityInterface
    public interface ProbeActivities {

        /**
         * Schedules {@code PROBE}.
         *
         * @return the activity output
         */
        @ActivityMethod(name = "PROBE")
        String probe();
    }

    /**
     * The non-retryable error type, duplicated here so the workflow class does
     * not need the activity hook's mutable state on the workflow thread.
     */
    static final class ActivityProbeName {
        static final String NON_RETRYABLE = "NON_RETRYABLE";

        private ActivityProbeName() {
        }
    }
}
