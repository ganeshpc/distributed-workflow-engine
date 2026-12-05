package com.workflowengine.history;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

/**
 * Reads {@code workflow_event}. Reads return events in {@code event_id} order.
 *
 * <p>Writes go through {@link WorkflowHistory#append}, which assigns ids from
 * {@code workflow_instance.last_event_id} inside the transition transaction.
 * This repository is a Spring singleton and holds no per-request state.
 */
public interface WorkflowEventRepository extends JpaRepository<WorkflowEventEntity, WorkflowEventKey> {

    /**
     * History for one execution, oldest event first.
     *
     * @param workflowInstanceId execution id
     * @return empty when this execution has no events
     */
    List<WorkflowEventEntity> findByWorkflowInstanceIdOrderByEventIdAsc(UUID workflowInstanceId);
}
