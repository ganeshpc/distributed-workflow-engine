package com.workflowengine.visibility;

import com.workflowengine.api.WorkflowStatus;
import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Reads {@code workflow_visibility} for {@code GET /api/v1/workflows}.
 *
 * <p>Request thread only. It does not read the projection or the history, and
 * it does not enqueue or index. Results can lag a committed append. Pages are
 * newest start time first, then workflow id descending, so a cursor does not
 * skip or repeat a committed row that stays put. {@code pageSize} is at most
 * {@link #MAX_PAGE_SIZE}.
 *
 * <p>Bad filters and tokens throw {@link InvalidWorkflowListException} (HTTP 400).
 * An empty match is an empty page, not an error. Spring singleton; no per-request state.
 */
@Service
@RequiredArgsConstructor
public class VisibilityQuery {

    /** Largest page the list will return. Larger requests are HTTP 400. */
    public static final int MAX_PAGE_SIZE = 100;

    /** Page size when the client omits {@code pageSize}. */
    public static final int DEFAULT_PAGE_SIZE = 100;

    private final EntityManager entityManager;

    /**
     * One page of the index.
     *
     * @param type exact workflow type, or null for every type; blank or longer than 64 is rejected
     * @param status exact status, or null for every status
     * @param startTimeFrom inclusive start-time lower bound, or null
     * @param startTimeTo exclusive start-time upper bound, or null; rejected when it is before {@code startTimeFrom}
     * @param pageSize 1..{@link #MAX_PAGE_SIZE}, or null for the default
     * @param nextPageToken opaque token from a previous page, or null for the first page
     * @return a page that contains no input, output, or idempotency key
     * @throws InvalidWorkflowListException when a filter or the token is rejected
     */
    @Transactional(readOnly = true)
    public VisibilityPage list(
            String type,
            WorkflowStatus status,
            Instant startTimeFrom,
            Instant startTimeTo,
            Integer pageSize,
            String nextPageToken
    ) {
        if (type != null && (type.isBlank() || type.length() > 64)) {
            throw new InvalidWorkflowListException("type");
        }
        int limit = pageSize == null ? DEFAULT_PAGE_SIZE : pageSize;
        if (limit < 1 || limit > MAX_PAGE_SIZE) {
            throw new InvalidWorkflowListException("pageSize");
        }
        if (startTimeFrom != null && startTimeTo != null && startTimeFrom.isAfter(startTimeTo)) {
            throw new InvalidWorkflowListException("startTimeFrom");
        }
        VisibilityPageToken.requireStorable(startTimeFrom);
        VisibilityPageToken.requireStorable(startTimeTo);
        VisibilityPageToken.VisibilityCursor cursor = null;
        if (nextPageToken != null) {
            if (nextPageToken.isBlank()) {
                throw new InvalidWorkflowListException("nextPageToken");
            }
            cursor = VisibilityPageToken.decode(nextPageToken);
        }

        StringBuilder sql = new StringBuilder("SELECT * FROM workflow_visibility WHERE 1 = 1");
        if (type != null) {
            sql.append(" AND workflow_type = :type");
        }
        if (status != null) {
            sql.append(" AND status = :status");
        }
        if (startTimeFrom != null) {
            sql.append(" AND start_time >= :startTimeFrom");
        }
        if (startTimeTo != null) {
            sql.append(" AND start_time < :startTimeTo");
        }
        if (cursor != null) {
            sql.append(" AND (start_time < :cursorStart")
                    .append(" OR (start_time = :cursorStart AND workflow_id < :cursorId))");
        }
        sql.append(" ORDER BY start_time DESC, workflow_id DESC");

        var query = entityManager.createNativeQuery(sql.toString(), WorkflowVisibilityEntity.class);
        if (type != null) {
            query.setParameter("type", type);
        }
        if (status != null) {
            query.setParameter("status", status.name());
        }
        if (startTimeFrom != null) {
            query.setParameter("startTimeFrom", startTimeFrom);
        }
        if (startTimeTo != null) {
            query.setParameter("startTimeTo", startTimeTo);
        }
        if (cursor != null) {
            query.setParameter("cursorStart", cursor.startTime());
            query.setParameter("cursorId", cursor.workflowId());
        }
        @SuppressWarnings("unchecked")
        List<WorkflowVisibilityEntity> rows = query.setMaxResults(limit + 1).getResultList();

        boolean more = rows.size() > limit;
        List<WorkflowVisibilityEntity> page = more ? rows.subList(0, limit) : rows;
        String token = null;
        if (more) {
            WorkflowVisibilityEntity last = page.get(page.size() - 1);
            token = VisibilityPageToken.encode(last.getStartTime(), last.getWorkflowId());
        }
        List<VisibilityPage.VisibilityHit> hits = new ArrayList<>(page.size());
        for (WorkflowVisibilityEntity row : page) {
            hits.add(new VisibilityPage.VisibilityHit(
                    row.getWorkflowId(),
                    row.getWorkflowType(),
                    row.getStatus(),
                    row.getStartTime(),
                    row.getCloseTime(),
                    row.getTaskQueue(),
                    row.getParentWorkflowId()));
        }
        return new VisibilityPage(List.copyOf(hits), token);
    }
}
