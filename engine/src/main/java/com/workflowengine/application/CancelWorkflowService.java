package com.workflowengine.application;

import com.workflowengine.runtime.WorkflowExecutor;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Accepts a client cancel and records {@code WORKFLOW_CANCEL_REQUESTED}.
 *
 * <p>Phase 23. The HTTP adapter calls this type. The append happens in
 * {@link WorkflowExecutor#cancel} under the instance lock. Cancel is
 * cooperative: workflow code observes the event and may run cleanup before
 * it closes as {@code CANCELED}. The first request appends and returns true
 * (HTTP 202). A second request while that one is still pending appends
 * nothing and returns false (HTTP 200). A closed execution is rejected. An
 * unknown id is rejected.
 *
 * <p>Runs on the HTTP request thread. Holds no per-request state. The
 * executor publishes a workflow task after commit when it scheduled one.
 * Phase 21: a process that does not hold the execution's stored shard appends
 * nothing and throws {@link com.workflowengine.shard.ShardNotOwnedException}
 * (HTTP 503). It does not acquire the shard. The shard is fenced before the
 * closed check, the same rule as a signal.
 */
@Service
@RequiredArgsConstructor
public class CancelWorkflowService {

    private final WorkflowExecutor executor;

    /**
     * Requests cancellation of {@code workflowId}.
     *
     * @param workflowId execution id
     * @return true when this call appended {@code WORKFLOW_CANCEL_REQUESTED}
     * @throws WorkflowNotFoundException when the id is unknown
     * @throws WorkflowClosedException when the execution is terminal and this process holds the shard
     * @throws com.workflowengine.shard.ShardNotOwnedException when this process does not hold the shard; nothing is appended
     */
    public boolean cancel(UUID workflowId) {
        return executor.cancel(workflowId);
    }
}
