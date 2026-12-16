package com.workflowengine.worker.workflow;

import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.sdk.WorkflowRuntime;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Adapter from a workflow task to {@link TimerSignalWorkflowImpl}.
 *
 * <p>Present only when {@code spring.profiles.active} includes {@code test}.
 * Production workers do not register {@code TIMER_SIGNAL}. The function runs
 * on a workflow-sdk thread. A worker failure is rethrown so the listener
 * reports it. Queries use the same class and append nothing.
 *
 * <p>Stateless Spring singleton under the test profile.
 */
@Component
@Profile("test")
public class TimerSignalWorkflowDecider implements WorkflowDecider {

    /** {@inheritDoc} */
    @Override
    public String workflowType() {
        return TimerSignalWorkflow.TYPE;
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalStateException when the workflow function fails the task
     */
    @Override
    public List<WorkflowCommand> decide(WorkflowTask task) {
        WorkflowRuntime.Decision decision = WorkflowRuntime.decide(TimerSignalWorkflowImpl.class, task);
        if (decision.failure() != null) {
            throw new IllegalStateException(decision.failure());
        }
        return decision.commands();
    }

    /**
     * {@inheritDoc}
     *
     * @throws IllegalArgumentException when the query name is unknown
     * @throws IllegalStateException when replay or the handler fails
     */
    @Override
    public String answerQuery(WorkflowTask task, String queryName, String queryPayloadJson) {
        WorkflowRuntime.QueryAnswer answer = WorkflowRuntime.query(
                TimerSignalWorkflowImpl.class, task, queryName, queryPayloadJson);
        if (answer.failure() != null) {
            if (answer.failure().startsWith("UNKNOWN_QUERY")) {
                throw new IllegalArgumentException(answer.failure());
            }
            throw new IllegalStateException(answer.failure());
        }
        return answer.result();
    }
}
