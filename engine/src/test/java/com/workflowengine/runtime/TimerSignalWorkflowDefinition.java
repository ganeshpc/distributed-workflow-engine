package com.workflowengine.runtime;

import com.workflowengine.domain.StepDefinition;
import com.workflowengine.domain.WorkflowDefinition;
import com.workflowengine.worker.workflow.TimerSignalWorkflow;

import java.util.List;

/**
 * Engine registration of {@code TIMER_SIGNAL} for Phase 17 tests.
 *
 * <p>Not a Spring bean by itself. {@link TimerSignalTestConfig} publishes it,
 * and only the Phase 17 test loads that configuration. ORDER's projection and
 * version counts are unchanged. The function schedules no activities, so the
 * step list is empty. The worker decider exists only on the {@code test} profile.
 *
 * <p>Immutable. No failure handling of its own.
 */
public final class TimerSignalWorkflowDefinition implements WorkflowDefinition {

    /** {@inheritDoc} */
    @Override
    public String type() {
        return TimerSignalWorkflow.TYPE;
    }

    /** {@inheritDoc} */
    @Override
    public int version() {
        return 1;
    }

    /** {@inheritDoc} */
    @Override
    public String workflowTaskQueue() {
        return TimerSignalWorkflow.TASK_QUEUE;
    }

    /** {@inheritDoc} */
    @Override
    public String activityTaskQueue() {
        return TimerSignalWorkflow.ACTIVITY_QUEUE;
    }

    /**
     * No projection rows. The function uses a timer and a signal, not activities.
     *
     * @return an empty list
     */
    @Override
    public List<StepDefinition> steps() {
        return List.of();
    }
}
