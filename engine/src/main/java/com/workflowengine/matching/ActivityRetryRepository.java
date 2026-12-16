package com.workflowengine.matching;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

/**
 * Spring Data access for {@link ActivityRetryEntity}.
 *
 * <p>The caller's transaction inserts, updates, and deletes. A missing row
 * means the activity was scheduled before Phase 23 or its final outcome was
 * already recorded. Thread safety is the persistence context.
 */
public interface ActivityRetryRepository extends JpaRepository<ActivityRetryEntity, ActivityRetryKey> {

    /**
     * Every retry row for one execution.
     *
     * @param workflowInstanceId execution id
     * @return matching rows; empty when none
     */
    List<ActivityRetryEntity> findByWorkflowInstanceId(UUID workflowInstanceId);
}
