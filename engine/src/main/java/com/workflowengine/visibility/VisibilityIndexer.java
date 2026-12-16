package com.workflowengine.visibility;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;

/**
 * Drains {@code visibility_task} into {@code workflow_visibility}.
 *
 * <p>Runs on the {@code visibility-} scheduler, not on the request thread and
 * not on {@code workflow-}. It does not read or write {@code workflow_instance}
 * or {@code workflow_step}. A pass locks at most {@code batch-size} due rows
 * ({@code FOR UPDATE SKIP LOCKED}, no high-water mark). Each row is upserted
 * and deleted in one transaction. The upsert changes a visibility row only when
 * {@code event_id} is greater than {@code last_event_id}, so a redelivery or an
 * older task cannot duplicate or regress it.
 *
 * <p>Two passes may overlap (startup and the scheduler, or two engine processes).
 * {@code SKIP LOCKED} keeps them off the same task. The conditional upsert keeps
 * the newer status if both apply the same execution.
 *
 * <p>A failed apply is logged with {@code workflowId} and {@code eventId}, the
 * task stays queued, and {@code not_before} moves one second ahead so the rest
 * of the pass can proceed. The next pass retries. The failure does not affect
 * workflow execution.
 *
 * <p>{@code workflow.visibility.enabled=false} stops the schedule only.
 * {@link #drain} and {@link #apply} still run when a test calls them.
 */
@Slf4j
@Component
public class VisibilityIndexer {

    /** Passes never claim more than this many tasks, whatever the configuration says. */
    static final int MAX_BATCH = 100;

    private static final String UPSERT = """
            INSERT INTO workflow_visibility (
                workflow_id, workflow_type, status, start_time, close_time, task_queue,
                parent_workflow_id, last_event_id)
            VALUES (
                :workflowId, :workflowType, :status, :startTime, :closeTime, :taskQueue,
                :parentWorkflowId, :eventId)
            ON CONFLICT (workflow_id) DO UPDATE SET
                workflow_type = EXCLUDED.workflow_type,
                status = EXCLUDED.status,
                close_time = EXCLUDED.close_time,
                task_queue = EXCLUDED.task_queue,
                parent_workflow_id = EXCLUDED.parent_workflow_id,
                last_event_id = EXCLUDED.last_event_id
            WHERE workflow_visibility.last_event_id < EXCLUDED.last_event_id
            """;

    private final EntityManager entityManager;
    private final TransactionTemplate transactionTemplate;
    private final int batchSize;
    private final boolean enabled;

    /**
     * @param entityManager task lock, upsert, and delete
     * @param transactionManager one transaction per task
     * @param batchSize configured cap; values above {@link #MAX_BATCH} are reduced
     * @param enabled when false, the schedule does not drain
     */
    public VisibilityIndexer(
            EntityManager entityManager,
            PlatformTransactionManager transactionManager,
            @Value("${workflow.visibility.batch-size:100}") int batchSize,
            @Value("${workflow.visibility.enabled:true}") boolean enabled
    ) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("workflow.visibility.batch-size must be >= 1");
        }
        this.entityManager = entityManager;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.batchSize = Math.min(batchSize, MAX_BATCH);
        this.enabled = enabled;
    }

    /** Startup pass so tasks committed while this process was down are not left for a full interval. */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        if (enabled) {
            drain();
        }
    }

    /** Periodic pass. The delay is {@code workflow.visibility.interval-ms}. */
    @Scheduled(
            fixedDelayString = "${workflow.visibility.interval-ms:1000}",
            scheduler = "visibilityTaskScheduler"
    )
    public void scheduled() {
        if (enabled) {
            drain();
        }
    }

    /**
     * Applies up to {@code batch-size} due tasks. Each task commits on its own.
     * An empty queue returns. A failure logs {@code workflowId} and delays that
     * task; the pass continues with the remaining budget.
     */
    public void drain() {
        int budget = batchSize;
        while (budget > 0) {
            try {
                Boolean applied = transactionTemplate.execute(status -> {
                    VisibilityTaskEntity task = lockNext();
                    if (task == null) {
                        return Boolean.FALSE;
                    }
                    applyLocked(task);
                    return Boolean.TRUE;
                });
                if (!Boolean.TRUE.equals(applied)) {
                    return;
                }
            } catch (TaskFailure failure) {
                log.error("visibility index failed workflowId={} eventId={}",
                        failure.workflowId, failure.eventId, failure.getCause());
                delay(failure.taskId);
            } catch (RuntimeException ex) {
                log.error("visibility index failed workflowId={}", (Object) null, ex);
                return;
            }
            budget--;
        }
    }

    /**
     * Applies one task by id if it is still queued. Used by tests that choose
     * the order. A missing row is a no-op (already deleted).
     *
     * @param taskId {@code visibility_task.id}
     */
    public void apply(UUID taskId) {
        transactionTemplate.executeWithoutResult(status -> {
            VisibilityTaskEntity task = entityManager.find(
                    VisibilityTaskEntity.class, taskId, LockModeType.PESSIMISTIC_WRITE);
            if (task == null) {
                return;
            }
            applyLocked(task);
        });
    }

    /**
     * Upserts when this task is newer, then deletes the task. Both commit together.
     *
     * @param task locked, managed row
     */
    private void applyLocked(VisibilityTaskEntity task) {
        try {
            entityManager.createNativeQuery(UPSERT)
                    .setParameter("workflowId", task.getWorkflowId())
                    .setParameter("workflowType", task.getWorkflowType())
                    .setParameter("status", task.getStatus().name())
                    .setParameter("startTime", task.getStartTime())
                    .setParameter("closeTime", task.getCloseTime())
                    .setParameter("taskQueue", task.getTaskQueue())
                    .setParameter("parentWorkflowId", task.getParentWorkflowId())
                    .setParameter("eventId", task.getEventId())
                    .executeUpdate();
            entityManager.remove(task);
        } catch (RuntimeException ex) {
            throw new TaskFailure(task.getId(), task.getWorkflowId(), task.getEventId(), ex);
        }
    }

    /**
     * Locks one due task. Uncommitted inserts are invisible, so a later commit
     * cannot hide an earlier one behind a watermark.
     *
     * @return locked task, or null when nothing is due
     */
    private VisibilityTaskEntity lockNext() {
        @SuppressWarnings("unchecked")
        List<VisibilityTaskEntity> rows = entityManager.createNativeQuery("""
                        SELECT * FROM visibility_task
                         WHERE not_before <= now()
                         ORDER BY not_before, id
                         LIMIT 1
                         FOR UPDATE SKIP LOCKED
                        """, VisibilityTaskEntity.class)
                .getResultList();
        return rows.isEmpty() ? null : rows.get(0);
    }

    /**
     * Pushes a failed task one second out so this pass can take a different row.
     * shortcut: the delay is fixed at 1s and retries are unlimited, raise it if a poison task should back off.
     *
     * @param taskId task that just failed
     */
    private void delay(UUID taskId) {
        try {
            transactionTemplate.executeWithoutResult(status -> entityManager.createNativeQuery("""
                            UPDATE visibility_task
                               SET not_before = now() + interval '1 second'
                             WHERE id = :id
                            """)
                    .setParameter("id", taskId)
                    .executeUpdate());
        } catch (RuntimeException ex) {
            log.error("visibility retry delay failed taskId={}", taskId, ex);
        }
    }

    /**
     * Carries the ids of a task whose apply rolled back. The scheduled pass logs
     * them and leaves the row queued.
     */
    private static final class TaskFailure extends RuntimeException {

        private final UUID taskId;
        private final UUID workflowId;
        private final long eventId;

        private TaskFailure(UUID taskId, UUID workflowId, long eventId, RuntimeException cause) {
            super(cause);
            this.taskId = taskId;
            this.workflowId = workflowId;
            this.eventId = eventId;
        }
    }
}
