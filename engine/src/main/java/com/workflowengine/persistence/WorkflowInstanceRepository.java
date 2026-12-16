package com.workflowengine.persistence;

import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import com.workflowengine.api.WorkflowStatus;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * Spring Data access for {@link WorkflowInstanceEntity}. Find methods always
 * load {@code steps} so snapshots and the executor see a complete aggregate.
 *
 * <p>Thread safety is the persistence-context boundary. Unique-key races on
 * {@code idempotency_key} surface as {@code DataIntegrityViolationException}.
 */
public interface WorkflowInstanceRepository extends JpaRepository<WorkflowInstanceEntity, UUID> {

    /**
     * Loads by id with steps.
     *
     * @param id workflow id
     * @return empty if missing
     */
    @Override
    @EntityGraph(attributePaths = "steps")
    Optional<WorkflowInstanceEntity> findById(UUID id);

    /**
     * Reloads the winner of an idempotent POST.
     *
     * @param idempotencyKey unique client key
     * @return empty if the key was never admitted
     */
    @EntityGraph(attributePaths = "steps")
    Optional<WorkflowInstanceEntity> findByIdempotencyKey(String idempotencyKey);

    /**
     * Shard stored at admission. Not recomputed from the id: a child or a
     * continue-as-new run keeps its parent's shard, which may disagree with
     * {@code floorMod(id.hashCode(), shardCount)}.
     *
     * @param id execution id
     * @return empty when the id has not been admitted
     */
    @Query("select i.shardId from WorkflowInstanceEntity i where i.id = :id")
    Optional<Integer> findShardIdById(@Param("id") UUID id);

    /**
     * Phase 2 leftover scan. Uses {@code idx_workflow_instance_status}.
     * Callers must ignore {@code FAILED} / {@code COMPLETED} even if passed in.
     *
     * @param statuses typically {@code PENDING} and {@code RUNNING}
     * @return aggregates with steps loaded
     */
    @EntityGraph(attributePaths = "steps")
    List<WorkflowInstanceEntity> findByStatusIn(Collection<WorkflowStatus> statuses);

    /**
     * Runs whose {@code parent_workflow_id} is {@code parentWorkflowId}.
     *
     * <p>A continue-as-new of the child copies the parent, so this list is every
     * run of every child the parent started, not only the first run of each.
     *
     * @param parentWorkflowId the run that started the children
     * @return matching runs with steps loaded; empty when there are none
     */
    @EntityGraph(attributePaths = "steps")
    List<WorkflowInstanceEntity> findByParentWorkflowId(UUID parentWorkflowId);

    /**
     * Every run in one continue-as-new chain, oldest {@code created_at} first.
     *
     * @param lineageId the first run's id
     * @return the chain with steps loaded; empty when the lineage does not exist
     */
    @EntityGraph(attributePaths = "steps")
    List<WorkflowInstanceEntity> findByLineageIdOrderByCreatedAtAsc(UUID lineageId);
}
