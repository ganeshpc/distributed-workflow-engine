package com.workflowengine.runtime;

import com.workflowengine.domain.StepDefinition;
import com.workflowengine.domain.WorkflowDefinition;
import com.workflowengine.worker.workflow.LifecycleWorkflow;

import java.util.List;

/**
 * Engine registration of {@code LIFECYCLE} for Phase 23 tests.
 *
 * <p>Not a Spring bean by itself. {@link LifecycleTestConfig} publishes it.
 * ORDER's projection and version counts are unchanged. The function schedules
 * one activity that is not in this list; the projection inserts that row when
 * the activity is scheduled. Immutable.
 */
public final class LifecycleWorkflowDefinition implements WorkflowDefinition {

    /** {@inheritDoc} */
    @Override
    public String type() {
        return LifecycleWorkflow.TYPE;
    }

    /** {@inheritDoc} */
    @Override
    public int version() {
        return 1;
    }

    /** {@inheritDoc} */
    @Override
    public String workflowTaskQueue() {
        return LifecycleWorkflow.TASK_QUEUE;
    }

    /** {@inheritDoc} */
    @Override
    public String activityTaskQueue() {
        return LifecycleWorkflow.ACTIVITY_QUEUE;
    }

    /**
     * No rows at admission. {@code PROBE} is inserted when it is scheduled.
     *
     * @return an empty list
     */
    @Override
    public List<StepDefinition> steps() {
        return List.of();
    }
}
