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
 * <p>Runs on the HTTP request thread. Holds no per-request state. Phase 21:
 * the append fences the stored shard once, the same rule as a signal. A
 * running child shares that shard and is not written in this transaction.
 * A process that does not hold the shard appends nothing and throws
 * {@link com.workflowengine.shard.ShardNotOwnedException} (HTTP 503). It does
 * not acquire the shard.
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
     * @throws WorkflowClosedException when the execution is already terminal and this process holds the shard
     * @throws com.workflowengine.shard.ShardNotOwnedException when this process does not hold the shard; nothing is appended
     */
    public void terminate(UUID workflowId) {
        executor.terminate(workflowId);
    }
}
