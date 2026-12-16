package com.workflowengine.worker.workflow;

import com.workflowengine.api.matching.TaskQueueNames;
import com.workflowengine.sdk.QueryMethod;
import com.workflowengine.sdk.SignalMethod;
import com.workflowengine.sdk.WorkflowMethod;

import java.time.Duration;

/**
 * Test workflow for durable timers, signals, and queries.
 *
 * <p>Not the ORDER saga. Registered only when the worker's {@code test} profile
 * is on, so ORDER's {@code @Version} counts stay unchanged. The input JSON
 * selects the mode: a value {@code timer} sleeps and then completes; otherwise
 * the function waits for the {@code ping} signal. {@link #phase} is the query
 * handler. It must not call {@code Workflow}.
 */
public interface TimerSignalWorkflow {

    /** Workflow type clients send and the decider registers. */
    String TYPE = "TIMER_SIGNAL";

    /** Workflow task queue. Queries use the same queue's query topic. */
    String TASK_QUEUE = TaskQueueNames.TIMER_SIGNAL_WORKFLOWS;

    /** Activity queue required by the definition. This function schedules no activities. */
    String ACTIVITY_QUEUE = TaskQueueNames.TIMER_SIGNAL_ACTIVITIES;

    /** How long {@code timer} mode sleeps. Tests move the engine clock by this amount. */
    Duration SLEEP = Duration.ofHours(1);

    /**
     * Sleeps, or waits for {@code ping}, depending on {@code input}.
     *
     * @param input workflow input JSON
     * @return {@code slept}, or the signal payload
     */
    @WorkflowMethod
    String run(String input);

    /**
     * Records one {@code ping} signal. Must not schedule work.
     *
     * @param payload JSON body of the signal
     */
    @SignalMethod
    void ping(String payload);

    /**
     * Reports how far {@link #run} got. Must not schedule work.
     *
     * @return {@code sleeping}, {@code slept}, {@code waiting}, or {@code signaled}
     */
    @QueryMethod
    String phase();
}
