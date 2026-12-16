package com.workflowengine.web;

import com.workflowengine.api.WorkflowStatus;

import java.time.Instant;
import java.util.UUID;

/**
 * One row of {@code GET /api/v1/workflows}. A visibility hit, not a projection snapshot.
 *
 * <p>No input, output, idempotency key, steps, or version. {@code taskQueue} is
 * null until Phase 15. The status can lag {@code GET /api/v1/workflows/{id}}.
 *
 * @param workflowId execution id
 * @param type workflow type
 * @param status indexed status
 * @param startTime instance start time
 * @param closeTime close time when the indexed status is terminal; otherwise null
 * @param taskQueue task queue, or null
 */
public record WorkflowListItem(
        UUID workflowId,
        String type,
        WorkflowStatus status,
        Instant startTime,
        Instant closeTime,
        String taskQueue
) {
}
