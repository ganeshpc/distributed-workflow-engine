package com.workflowengine.runtime;

import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.persistence.WorkflowStepEntity;
import com.workflowengine.shard.ShardOwnership;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

/**
 * Applies the engine-clock deadlines: an activity attempt's
 * {@code deadline_at}, its {@code heartbeat_deadline_at}, and the outstanding
 * workflow task's deadline. The same pass promotes an activity retry whose
 * wait has elapsed.
 *
 * <p>A due start-to-close deadline fails that attempt with {@code TIMED_OUT}.
 * A due heartbeat deadline fails it with {@code HEARTBEAT_TIMEOUT}. If the
 * activity's retry policy allows another attempt, the executor schedules that
 * attempt and appends nothing. Otherwise it appends {@code ACTIVITY_TIMED_OUT}
 * with the final attempt and schedules a workflow task, so the worker's
 * decision code decides what the failure means. The activity is not
 * interrupted. A late result is discarded because the token was consumed.
 *
 * <p>A due <strong>workflow-task timeout</strong> means a worker received the
 * task and did not answer in time (crashed, hung, or the publish was lost).
 * The executor appends {@code WORKFLOW_TASK_TIMED_OUT} and a new
 * {@code WORKFLOW_TASK_SCHEDULED} with the next attempt; a late completion for
 * the timed-out task is discarded. This keeps a crashed decision from stalling
 * the execution. When those deadlines are not due, the same pass republishes a
 * workflow task whose sticky schedule-to-start deadline has passed. That
 * republish appends no event.
 *
 * <p>Depends on {@link WorkflowInstanceRepository} for the scan. It does not
 * call {@link WorkflowDispatcher}. Phase 21: a deadline, including a heartbeat
 * deadline, is written only for a shard this process holds, and a due
 * {@code activity_retry} wait is promoted only for that shard. Runs on the
 * scheduler thread and once at
 * {@link ApplicationReadyEvent}. Spring singleton. Terminal executions are
 * never selected. A null deadline is never due. This is not a durable timer.
 * {@link TimerPoller} fires due rows in {@code workflow_timer}.
 *
 * <p>Failure handling: {@link WorkflowExecutor#timeoutIfDue} logs
 * infrastructure failures and the next poll retries. Disabling
 * {@code workflow.timeout.enabled} stops this scan only.
 */
@Slf4j
@Component
public class TimeoutPoller {

    private final WorkflowInstanceRepository instances;
    private final WorkflowExecutor executor;
    private final ShardOwnership ownership;
    private final Clock clock;
    private final boolean enabled;

    /**
     * Builds the poller. A disabled flag makes every scan a no-op.
     *
     * @param instances open-execution query with steps loaded
     * @param executor writer of the timeout transaction
     * @param ownership skips executions on shards this process does not serve
     * @param clock same clock that stamped the deadlines
     * @param enabled when false, scans are no-ops
     */
    public TimeoutPoller(
            WorkflowInstanceRepository instances,
            WorkflowExecutor executor,
            ShardOwnership ownership,
            Clock clock,
            @Value("${workflow.timeout.enabled:true}") boolean enabled
    ) {
        this.instances = instances;
        this.executor = executor;
        this.ownership = ownership;
        this.clock = clock;
        this.enabled = enabled;
    }

    /** Startup pass so a deadline that elapsed while the process was down is applied immediately. */
    @EventListener(ApplicationReadyEvent.class)
    public void onReady() {
        scan();
    }

    /** Periodic pass. The delay is {@code workflow.timeout.interval-ms}, not a timeout itself. */
    @Scheduled(fixedDelayString = "${workflow.timeout.interval-ms:2000}")
    public void scheduled() {
        scan();
    }

    /**
     * Loads open executions and asks the executor to time out each one with a
     * due activity or workflow-task deadline.
     */
    public void scan() {
        if (!enabled) {
            return;
        }
        Instant now = clock.instant();
        List<WorkflowInstanceEntity> running = instances.findByStatusIn(
                List.of(WorkflowStatus.PENDING, WorkflowStatus.RUNNING, WorkflowStatus.COMPENSATING));
        for (WorkflowInstanceEntity instance : running) {
            if (!ownership.ownsOrPrefers(instance.getShardId())) {
                continue;
            }
            if (expired(instance, now)) {
                log.info("timeout due workflowId={} type={} status={} version={}",
                        instance.getId(), instance.getType(), instance.getStatus(), instance.getVersion());
                executor.timeoutIfDue(instance.getId());
            } else {
                executor.republishWorkflowTaskIfNeeded(instance.getId());
            }
            executor.promoteDueActivityRetries(instance.getId());
        }
    }

    /**
     * True when a {@code RUNNING} activity or the outstanding workflow task is past its deadline.
     *
     * @param instance aggregate with steps loaded
     * @param now engine clock instant for this pass
     * @return false when every deadline is null or in the future
     */
    private static boolean expired(WorkflowInstanceEntity instance, Instant now) {
        boolean workflowTaskDue = instance.getWorkflowTaskScheduledEventId() != null
                && WorkflowExecutor.deadlineDue(instance.getWorkflowTaskDeadlineAt(), now);
        return workflowTaskDue || instance.getSteps().stream()
                .filter(step -> step.getStatus() == StepStatus.RUNNING)
                .anyMatch(step -> WorkflowExecutor.deadlineDue(step.getDeadlineAt(), now)
                        || WorkflowExecutor.deadlineDue(step.getHeartbeatDeadlineAt(), now));
    }
}
