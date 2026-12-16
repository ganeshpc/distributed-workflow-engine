package com.workflowengine.matching;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

/**
 * Spring Data access for {@link WorkflowStickyEntity}.
 *
 * <p>The primary key is the workflow id. At most one sticky assignment exists
 * per execution. Thread safety is the persistence-context boundary.
 */
public interface WorkflowStickyRepository extends JpaRepository<WorkflowStickyEntity, UUID> {
}
