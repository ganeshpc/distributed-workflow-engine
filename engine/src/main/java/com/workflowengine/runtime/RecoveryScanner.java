package com.workflowengine.runtime;

import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.shard.ShardOwnership;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Republishes tasks that history records as outstanding but that may never
 * have reached a worker.
 *
 * <p>For each open execution ({@code PENDING}, {@code RUNNING},
 * {@code COMPENSATING}) the scanner reads the history and derives the
 * outstanding workflow task: the newest {@code WORKFLOW_TASK_SCHEDULED} that no
 * {@code WORKFLOW_TASK_COMPLETED}, {@code _FAILED}, or {@code _TIMED_OUT}
 * answers. It submits the execution to {@link WorkflowDispatcher} when that
 * task's dispatch time has come and this process has not published it, or when
 * a {@code RUNNING} activity's {@code next_attempt_at} is due inside its
 * deadline. {@link WorkflowExecutor#run} then publishes; it appends nothing.
 *
 * <p>After a crash the executor's record of published workflow tasks is empty,
 * so the startup pass republishes every outstanding workflow task. That is how
 * a workflow task lost between its commit and its publish is recovered. A due
 * activity deadline is not submitted; {@link TimeoutPoller} records the
 * timeout. Terminal executions are never selected, and idempotent
 * {@code POST} never submits.
 *
 * <p>An open execution whose history has no workflow-task event was admitted
 * by Phase 13 code. Phase 14 does not resume it; the scanner logs a warning and
 * skips it. A disagreement between the history and the mutable-state columns is
 * logged as an error and skipped.
 *
 * <p>Phase 21: only executions on a shard this process holds or prefers are
 * submitted. A result for another server's shard is that server's to append.
 * After a lease moves, the next pass publishes the outstanding task. A due
 * {@code activity_retry} row in {@code WAITING} is submitted the same way;
 * {@link WorkflowExecutor#run} fences the shard before it promotes that row.
 * A non-owner leaves the row waiting.
 *
 * <p>Runs on the scheduler thread and once at {@link ApplicationReadyEvent}.
 * Spring singleton. A failure on one execution is logged and does not stop the
 * pass.
 */
@Slf4j
@Component
public class RecoveryScanner {

    private final WorkflowInstanceRepository instances;
    private final WorkflowHistory history;
    private final WorkflowDispatcher dispatcher;
    private final WorkflowExecutor executor;
    private final ShardOwnership ownership;
    private final Clock clock;
    private final boolean enabled;

    /**
     * Builds the scanner.
     *
     * @param instances open-execution query with steps loaded
     * @param history read before any decision
     * @param dispatcher submit-once per inflight id
     * @param executor answers whether this process already published a workflow task
     * @param ownership skips executions on shards this process does not serve
     * @param clock dispatch and republish due-time clock
     * @param enabled when false, scans are no-ops
     */
    public RecoveryScanner(
            WorkflowInstanceRepository instances,
            WorkflowHistory history,
            WorkflowDispatcher dispatcher,
            WorkflowExecutor executor,
            ShardOwnership ownership,
            Clock clock,
            @Value("${workflow.recovery.enabled:true}") boolean enabled
    ) {
        this.instances = instances;
        this.history = history;
        this.dispatcher = dispatcher;
        this.executor = executor;
        this.ownership = ownership;
        this.clock = clock;
        this.enabled = enabled;
    }

    /** Startup pass so outstanding tasks are republished without waiting for the interval. */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        scan();
    }

    /** Periodic pass for retry backoff, failed publishes, and activity republish times. */
    @Scheduled(fixedDelayString = "${workflow.recovery.interval-ms:2000}")
    public void scheduled() {
        scan();
    }

    /**
     * Loads open executions and submits those with something due.
     */
    public void scan() {
        if (!enabled) {
            return;
        }
        Instant now = clock.instant();
        List<WorkflowInstanceEntity> open = instances.findByStatusIn(
                List.of(WorkflowStatus.PENDING, WorkflowStatus.RUNNING, WorkflowStatus.COMPENSATING));
        for (WorkflowInstanceEntity instance : open) {
            try {
                if (!ownership.ownsOrPrefers(instance.getShardId())) {
                    continue;
                }
                if (!ownership.prepareAppend(instance.getShardId())) {
                    continue;
                }
                if (due(instance, now)) {
                    log.info("recovery submit workflowId={} type={} status={} version={}",
                            instance.getId(), instance.getType(), instance.getStatus(), instance.getVersion());
                    dispatcher.submit(instance.getId());
                }
            } catch (RuntimeException ex) {
                log.error("recovery failure workflowId={}", instance.getId(), ex);
            }
        }
    }

    /**
     * Whether this execution has a task to republish.
     *
     * @param instance open execution with steps loaded
     * @param now engine clock instant for this pass
     * @return true when the scanner should submit it
     */
    private boolean due(WorkflowInstanceEntity instance, Instant now) {
        List<WorkflowEventEntity> recorded = history.read(instance.getId());
        if (recorded.stream().noneMatch(event -> event.getEventType() == HistoryEventType.WORKFLOW_TASK_SCHEDULED)) {
            log.warn("recovery skipped workflowId={} type={} status={} version={} reason=no_workflow_task_history",
                    instance.getId(), instance.getType(), instance.getStatus(), instance.getVersion());
            return false;
        }
        Long outstanding = outstandingWorkflowTask(recorded);
        if (!Objects.equals(outstanding, instance.getWorkflowTaskScheduledEventId())) {
            log.error("recovery skipped workflowId={} type={} status={} version={} historyTask={} rowTask={} "
                            + "reason=history_row_mismatch",
                    instance.getId(), instance.getType(), instance.getStatus(), instance.getVersion(),
                    outstanding, instance.getWorkflowTaskScheduledEventId());
            return false;
        }
        boolean workflowTaskDue = outstanding != null
                && !executor.workflowTaskPublished(instance.getId(), outstanding)
                && (instance.getWorkflowTaskDispatchAt() == null || !instance.getWorkflowTaskDispatchAt().isAfter(now));
        boolean activityDue = instance.getSteps().stream()
                .anyMatch(step -> WorkflowExecutor.activityRepublishDue(step, now));
        return workflowTaskDue || activityDue;
    }

    /**
     * Newest {@code WORKFLOW_TASK_SCHEDULED} id that no workflow-task result or
     * timeout references.
     *
     * @param recorded history, oldest first
     * @return outstanding task id, or null when none is outstanding
     */
    static Long outstandingWorkflowTask(List<WorkflowEventEntity> recorded) {
        Set<Long> answered = new HashSet<>();
        Long newest = null;
        for (WorkflowEventEntity event : recorded) {
            switch (event.getEventType()) {
                case WORKFLOW_TASK_SCHEDULED -> newest = event.getEventId();
                case WORKFLOW_TASK_COMPLETED, WORKFLOW_TASK_FAILED, WORKFLOW_TASK_TIMED_OUT ->
                        answered.add(event.getScheduledEventId());
                default -> {
                }
            }
        }
        return newest == null || answered.contains(newest) ? null : newest;
    }
}
