package com.workflowengine.application;

import com.workflowengine.runtime.WorkflowExecutor;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * Accepts a client signal and records it in history.
 *
 * <p>Phase 17. The HTTP adapter calls this type. The append happens in
 * {@link WorkflowExecutor#signal} under the instance lock. A signal to a
 * closed execution is rejected. An unknown id is rejected. The payload is
 * not logged. This service holds no per-request state.
 *
 * <p>Runs on the HTTP request thread. The executor publishes a workflow task
 * after commit when it scheduled one. Phase 21: a process that does not hold
 * the execution's stored shard appends nothing and throws
 * {@link com.workflowengine.shard.ShardNotOwnedException} (HTTP 503). It does
 * not acquire the shard. An unknown id is still
 * {@link WorkflowNotFoundException}.
 */
@Service
@RequiredArgsConstructor
public class SignalWorkflowService {

    /** Longest signal name stored on {@code workflow_event.event_name}. */
    public static final int MAX_NAME_LENGTH = 128;

    private final WorkflowExecutor executor;

    /**
     * Appends {@code WORKFLOW_SIGNALED} for {@code name}.
     *
     * @param workflowId execution id; unknown ids throw
     * @param name signal name, 1..128 characters; not blank
     * @param payloadJson JSON body; not null or blank; not logged
     * @throws BadWorkflowRequestException when the name or body is invalid
     * @throws WorkflowNotFoundException when the id is unknown
     * @throws WorkflowClosedException when the execution is terminal and this process holds the shard
     * @throws com.workflowengine.shard.ShardNotOwnedException when this process does not hold the shard; nothing is appended
     */
    public void signal(UUID workflowId, String name, String payloadJson) {
        if (name == null || name.isBlank() || name.length() > MAX_NAME_LENGTH) {
            throw new BadWorkflowRequestException("signal name is required (1..128 chars)");
        }
        if (payloadJson == null || payloadJson.isBlank()) {
            throw new BadWorkflowRequestException("signal body is required");
        }
        executor.signal(workflowId, name, payloadJson);
    }
}
