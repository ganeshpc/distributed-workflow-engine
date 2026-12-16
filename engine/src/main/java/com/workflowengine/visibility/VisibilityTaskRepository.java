package com.workflowengine.visibility;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

/**
 * Spring Data access for {@link VisibilityTaskEntity}. The indexer locks rows
 * with its own query; this type is the insert and test path.
 *
 * <p>Thread safety is the persistence-context boundary. Deletes happen in the
 * indexer's transaction after a successful upsert.
 */
public interface VisibilityTaskRepository extends JpaRepository<VisibilityTaskEntity, UUID> {

    /**
     * Tasks still queued for one execution.
     *
     * @param workflowId execution id
     * @return empty after the indexer has consumed them
     */
    List<VisibilityTaskEntity> findByWorkflowId(UUID workflowId);
}
