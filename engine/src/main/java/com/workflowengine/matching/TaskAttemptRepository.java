package com.workflowengine.matching;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Spring Data access for {@link TaskAttemptEntity}.
 *
 * <p>Lookups are by the token or by the attempt identity. The token lookup is
 * how a completion is authenticated. There is no query that lists tokens for
 * logging. Thread safety is the persistence-context boundary. The caller's
 * transaction is the one that inserts and deletes.
 */
public interface TaskAttemptRepository extends JpaRepository<TaskAttemptEntity, String> {

    /**
     * Loads every outstanding attempt of one kind for one execution.
     *
     * @param workflowInstanceId execution id
     * @param kind workflow task or activity task
     * @return matching rows; empty when none are outstanding
     */
    List<TaskAttemptEntity> findByWorkflowInstanceIdAndKind(UUID workflowInstanceId, TaskKind kind);

    /**
     * Every outstanding attempt for one execution, of either kind.
     *
     * @param workflowInstanceId execution id
     * @return matching rows; empty when none are outstanding
     */
    List<TaskAttemptEntity> findByWorkflowInstanceId(UUID workflowInstanceId);

    /**
     * Loads the row for one attempt identity.
     *
     * @param workflowInstanceId execution id
     * @param kind workflow task or activity task
     * @param scheduledEventId scheduling event id
     * @param attempt attempt number
     * @return the row, or empty when that attempt has no token
     */
    Optional<TaskAttemptEntity> findByWorkflowInstanceIdAndKindAndScheduledEventIdAndAttempt(
            UUID workflowInstanceId,
            TaskKind kind,
            long scheduledEventId,
            int attempt
    );
}
