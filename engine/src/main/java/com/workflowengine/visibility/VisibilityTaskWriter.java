package com.workflowengine.visibility;

import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Queues one visibility task per append transaction.
 *
 * <p>{@link com.workflowengine.history.WorkflowHistory} calls {@link #enqueue}
 * from {@code append} and {@code persist}. Later calls in the same transaction
 * replace the snapshot, so the row describes the state after the last event,
 * not each event. The insert runs in {@code beforeCommit} with a
 * client-generated id. Inserting earlier, while the instance is still being
 * updated, would flush that dirty row once per event and increment
 * {@code @Version} more than once.
 *
 * <p>The snapshot copies {@code shard_id} from the instance. Callers fence
 * that shard before {@code append} or {@code persist}. This insert runs in
 * {@code beforeCommit} of the same transaction, so a rejected fence rolls
 * the task back with the history and two servers do not each enqueue it.
 *
 * <p>Spring singleton. The pending snapshot lives on the thread-bound
 * transaction, not on this instance. No task is written if the transaction
 * rolls back. A failure to insert rolls the append back with it, so a committed
 * history event is not left without its task. Indexer failures are separate
 * and do not use this type.
 */
@Component
@RequiredArgsConstructor
public class VisibilityTaskWriter {

    private static final Object RESOURCE = new Object();

    private final EntityManager entityManager;

    /**
     * Remembers the execution's state after the newest event so far in this transaction.
     *
     * <p>Does not insert and does not flush. Must run inside the append transaction.
     *
     * @param instance projection row after the event was applied; not null
     * @param databaseNow PostgreSQL {@code now()} for this transaction when the
     *     caller has one; used as the close time only when {@code instance} is terminal
     */
    public void enqueue(WorkflowInstanceEntity instance, Instant databaseNow) {
        if (instance.getId() == null || instance.getLastEventId() < 1) {
            throw new IllegalStateException("visibility task requires an appended event");
        }
        if (instance.getType() == null || instance.getStatus() == null) {
            throw new IllegalStateException("visibility task requires type and status");
        }
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            throw new IllegalStateException("visibility task requires a transaction");
        }
        boolean closed = terminal(instance.getStatus());
        PendingTask task = new PendingTask(
                UUID.randomUUID(),
                instance.getId(),
                instance.getShardId(),
                instance.getLastEventId(),
                instance.getType(),
                instance.getStatus(),
                instance.getCreatedAt(),
                closed ? databaseNow : null,
                instance.getTaskQueue(),
                instance.getParentWorkflowId());
        List<PendingTask> pending = pendingTasks();
        pending.removeIf(existing -> existing.workflowId().equals(task.workflowId()));
        pending.add(task);
    }

    /**
     * Inserts the transaction's one task. Runs from {@code beforeCommit}, then
     * flushes so the insert commits with the history. The instance, if dirty,
     * flushes in that same flush and {@code @Version} rises once.
     */
    private void insertPending() {
        if (!TransactionSynchronizationManager.hasResource(RESOURCE)) {
            return;
        }
        @SuppressWarnings("unchecked")
        List<PendingTask> pending = (List<PendingTask>) TransactionSynchronizationManager.getResource(RESOURCE);
        if (pending.isEmpty()) {
            return;
        }
        List<PendingTask> copy = List.copyOf(pending);
        pending.clear();
        for (PendingTask task : copy) {
            Instant start = task.startTime() != null ? task.startTime() : loadCreatedAt(task.workflowId());
            boolean closed = terminal(task.status());
            Instant close = task.closeTime();
            if (closed && close == null) {
                close = loadNow();
            }
            VisibilityTaskEntity row = new VisibilityTaskEntity();
            row.setId(task.id());
            row.setWorkflowId(task.workflowId());
            row.setShardId(task.shardId());
            row.setEventId(task.eventId());
            row.setWorkflowType(task.type());
            row.setStatus(task.status());
            row.setStartTime(start);
            row.setCloseTime(closed ? close : null);
            row.setTaskQueue(task.taskQueue());
            row.setParentWorkflowId(task.parentWorkflowId());
            row.setNotBefore(Instant.EPOCH);
            entityManager.persist(row);
        }
        entityManager.flush();
    }

    /**
     * Reads {@code created_at} when the managed instance did not have it yet.
     * Used only from {@code beforeCommit}. Not the indexer's path.
     *
     * @param workflowId execution id
     * @return database start time
     */
    private Instant loadCreatedAt(UUID workflowId) {
        Object value = entityManager.createNativeQuery(
                        "select created_at from workflow_instance where id = ?1")
                .setParameter(1, workflowId)
                .getSingleResult();
        Instant start = toInstant(value);
        if (start == null) {
            throw new IllegalStateException("visibility task requires start time workflowId=" + workflowId);
        }
        return start;
    }

    /**
     * Transaction clock for a terminal close when the caller passed no {@code databaseNow}.
     *
     * @return PostgreSQL {@code now()}
     */
    private Instant loadNow() {
        return toInstant(entityManager.createNativeQuery("select now()").getSingleResult());
    }

    private List<PendingTask> pendingTasks() {
        if (TransactionSynchronizationManager.hasResource(RESOURCE)) {
            @SuppressWarnings("unchecked")
            List<PendingTask> existing =
                    (List<PendingTask>) TransactionSynchronizationManager.getResource(RESOURCE);
            return existing;
        }
        List<PendingTask> created = new ArrayList<>();
        TransactionSynchronizationManager.bindResource(RESOURCE, created);
        TransactionSynchronizationManager.registerSynchronization(new EnqueueSynchronization());
        return created;
    }

    private void unbind() {
        if (TransactionSynchronizationManager.hasResource(RESOURCE)) {
            TransactionSynchronizationManager.unbindResource(RESOURCE);
        }
    }

    private static boolean terminal(WorkflowStatus status) {
        return status == WorkflowStatus.COMPLETED
                || status == WorkflowStatus.FAILED
                || status == WorkflowStatus.COMPENSATED
                || status == WorkflowStatus.CONTINUED_AS_NEW
                || status == WorkflowStatus.CANCELED
                || status == WorkflowStatus.TERMINATED;
    }

    private static Instant toInstant(Object value) {
        return switch (value) {
            case null -> null;
            case Instant instant -> instant;
            case OffsetDateTime offset -> offset.toInstant();
            case ZonedDateTime zoned -> zoned.toInstant();
            case Timestamp timestamp -> timestamp.toInstant();
            default -> throw new IllegalStateException("unexpected timestamp type " + value.getClass().getName());
        };
    }

    /**
     * Writes the queued snapshot before the append transaction commits, and drops
     * the thread-local list when the transaction ends.
     */
    private final class EnqueueSynchronization implements TransactionSynchronization {

        @Override
        public void beforeCommit(boolean readOnly) {
            if (!readOnly) {
                insertPending();
            }
        }

        @Override
        public void afterCompletion(int status) {
            unbind();
        }
    }

    /**
     * State copied off the projection at enqueue time. Not a table row yet.
     *
     * @param id task id
     * @param workflowId execution id
     * @param shardId execution shard, copied after the fence
     * @param eventId last event id in this transaction
     * @param type workflow type
     * @param status status after the latest event
     * @param startTime {@code created_at}, or null until {@code beforeCommit} reloads it
     * @param closeTime transaction time when {@code status} is terminal; otherwise null
     * @param taskQueue workflow task queue copied from the instance, or null
     * @param parentWorkflowId parent run when this execution is a child; otherwise null
     */
    private record PendingTask(
            UUID id,
            UUID workflowId,
            int shardId,
            long eventId,
            String type,
            WorkflowStatus status,
            Instant startTime,
            Instant closeTime,
            String taskQueue,
            UUID parentWorkflowId
    ) {
    }
}
