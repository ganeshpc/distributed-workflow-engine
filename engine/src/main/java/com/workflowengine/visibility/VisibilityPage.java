package com.workflowengine.visibility;

import com.workflowengine.api.WorkflowStatus;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * One page of the visibility index. The list HTTP body is mapped from this;
 * it is not a projection snapshot.
 *
 * <p>Immutable. {@code workflows} is never null. {@code nextPageToken} is null
 * when this page is the last. No input, output, or idempotency key.
 *
 * @param workflows rows in start-time order, newest first; never null
 * @param nextPageToken opaque cursor for the following page, or null
 */
public record VisibilityPage(List<VisibilityHit> workflows, String nextPageToken) {

    /**
     * One searchable execution. Fields are the visibility row, not the projection.
     *
     * @param workflowId execution id
     * @param type workflow type
     * @param status indexed status, which may lag the projection
     * @param startTime instance {@code created_at}
     * @param closeTime close time when the indexed status is terminal; otherwise null
     * @param taskQueue workflow task queue, or null
     * @param parentWorkflowId parent run when this execution is a child; otherwise null
     */
    public record VisibilityHit(
            UUID workflowId,
            String type,
            WorkflowStatus status,
            Instant startTime,
            Instant closeTime,
            String taskQueue,
            UUID parentWorkflowId
    ) {
    }
}
