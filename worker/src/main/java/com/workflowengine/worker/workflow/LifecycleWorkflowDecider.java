package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.sdk.WorkflowRuntime;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Adapter from a workflow task to {@link LifecycleWorkflow}.
 *
 * <p>Present only when {@code spring.profiles.active} includes {@code test}.
 * Production workers do not register {@code LIFECYCLE}. The function runs on
 * a workflow-sdk thread. A worker failure is rethrown so the listener reports
 * it. Stateless Spring singleton under the test profile.
 */
@Component
@Profile("test")
public class LifecycleWorkflowDecider implements WorkflowDecider {

    /** {@inheritDoc} */
    @Override
    public String workflowType() {
        return LifecycleWorkflow.TYPE;
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalStateException when the workflow function fails the task
     */
    @Override
    public List<WorkflowCommand> decide(WorkflowTask task) {
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(LifecycleWorkflow.class, task);
        if (decision.failure() != null) {
            throw new IllegalStateException(decision.failure());
        }
        return decision.commands();
    }
}
