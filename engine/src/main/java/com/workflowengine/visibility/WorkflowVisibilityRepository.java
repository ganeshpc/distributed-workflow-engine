package com.workflowengine.visibility;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

/**
 * Spring Data access for {@link WorkflowVisibilityEntity}.
 *
 * <p>The list query uses a cursor predicate rather than this interface.
 * Tests load a row by id after the indexer commits. Thread safety is the
 * persistence-context boundary.
 */
public interface WorkflowVisibilityRepository extends JpaRepository<WorkflowVisibilityEntity, UUID> {
}
