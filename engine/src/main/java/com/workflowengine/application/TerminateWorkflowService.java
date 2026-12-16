package com.workflowengine.application;

import com.workflowengine.runtime.WorkflowExecutor;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Terminates an execution immediately.
 *
 * <p>Phase 23. The HTTP adapter calls this type.
 * {@link WorkflowExecutor#terminate} appends {@code WORKFLOW_TERMINATED}
 * under the instance lock and closes the execution as {@code TERMINATED}.
 * Workflow code does not run. Once that event is committed, activity
 * results, workflow-task completions, timers, and signals for the execution
 * append nothing. A closed execution is rejected. An unknown id is rejected.
 *
 * <p>Runs on the HTTP request thread. Holds no per-request state. With Phase
 * 21 shard ownership, this append belongs on the owning server, the same
 * rule as a signal. This process does not enforce that yet.
 */
@Service
@RequiredArgsConstructor
public class TerminateWorkflowService {

    private final WorkflowExecutor executor;

    /**
     * Terminates {@code workflowId}.
     *
     * @param workflowId execution id
     * @throws WorkflowNotFoundException when the id is unknown
     * @throws WorkflowClosedException when the execution is already terminal
     */
    public void terminate(UUID workflowId) {
        executor.terminate(workflowId);
    }
}
