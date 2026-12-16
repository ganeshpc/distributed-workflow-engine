package com.workflowengine.web;

import java.util.List;

/**
 * Page returned by {@code GET /api/v1/workflows}.
 *
 * <p>{@code workflows} is never null. {@code nextPageToken} is null on the last
 * page. Pass that token back unchanged; it is opaque. This body is not the
 * {@code GET /{id}} snapshot.
 *
 * @param workflows this page, newest start time first
 * @param nextPageToken cursor for the next page, or null
 */
public record WorkflowListResponse(List<WorkflowListItem> workflows, String nextPageToken) {
}
