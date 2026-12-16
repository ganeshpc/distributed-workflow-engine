package com.workflowengine.matching;

import com.workflowengine.api.matching.TaskQueueNames;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowStepEntity;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Writes and reads matching state for outstanding tasks.
 *
 * <p>A <strong>task token</strong> is {@link UUID#randomUUID()}, stored as the
 * primary key of {@code task_attempt}. It is not derived from the workflow id
 * and this class never logs it. The scheduling transaction calls
 * {@link #mintWorkflow} or {@link #mintActivity}. Publish calls
 * {@link #routeOutstanding} to choose the normal queue or the sticky queue.
 * A completion calls {@link #find} and then {@link #consume} in the same
 * transaction that appends history. A missing row means the token is unknown,
 * stale, or already used; the caller appends nothing.
 *
 * <p><strong>Stickiness</strong>: {@link #assignSticky} records the worker
 * queue and the last event that worker was given. {@link #routeOutstanding}
 * sends the next workflow task there until {@code schedule_to_start_deadline_at},
 * then {@link #forceNormal} deletes the assignment so the same attempt is
 * published on the normal queue with full history. Cache-miss uses the same
 * redirect. None of these updates append history or dirty the instance row,
 * so {@code @Version} does not change.
 *
 * <p>Must be called inside the caller's transaction ({@code MANDATORY}).
 * Spring singleton. The instance row lock the caller already holds is what
 * serializes two writers. Failure handling: a database error propagates to
 * that caller.
 */
@Slf4j
@Service
public class TaskAttempts {

    private final TaskAttemptRepository attempts;
    private final WorkflowStickyRepository stickies;
    private final long stickyScheduleToStartMs;

    /**
     * Builds the matching writer.
     *
     * @param attempts outstanding attempt rows
     * @param stickies sticky assignments
     * @param stickyScheduleToStartMs how long a sticky delivery may wait, in
     * milliseconds; zero means the next routing check treats it as due; negative
     * is treated as zero
     */
    public TaskAttempts(
            TaskAttemptRepository attempts,
            WorkflowStickyRepository stickies,
            @Value("${workflow.matching.sticky-schedule-to-start-ms:5000}") long stickyScheduleToStartMs
    ) {
        this.attempts = attempts;
        this.stickies = stickies;
        this.stickyScheduleToStartMs = Math.max(stickyScheduleToStartMs, 0);
    }

    /**
     * Inserts a token for the instance's current outstanding workflow task.
     *
     * <p>Replaces any previous workflow-task token for the execution, so the
     * old token becomes unknown. Call after the {@code WORKFLOW_TASK_SCHEDULED}
     * event has been applied to the instance.
     *
     * @param instance managed row whose outstanding workflow task is set; its
     * {@code taskQueue} is the normal queue
     * @return the new row, routing {@link TaskRouting#PENDING}
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public TaskAttemptEntity mintWorkflow(WorkflowInstanceEntity instance) {
        attempts.deleteAll(attempts.findByWorkflowInstanceIdAndKind(instance.getId(), TaskKind.WORKFLOW));
        attempts.flush();
        TaskAttemptEntity row = newRow(instance.getId(), TaskKind.WORKFLOW, instance.getTaskQueue(),
                instance.getWorkflowTaskScheduledEventId(), instance.getWorkflowTaskAttempt(), null);
        log.info("workflow task token minted workflowId={} eventId={} attempt={} queue={}",
                instance.getId(), row.getScheduledEventId(), row.getAttempt(), row.getQueueName());
        return attempts.save(row);
    }

    /**
     * Inserts a token for one running activity attempt.
     *
     * @param instance execution the step belongs to
     * @param step running step whose {@code scheduledEventId} and attempt are set
     * @param queue activity task queue; not null
     * @return the new row, routing {@link TaskRouting#NORMAL}
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public TaskAttemptEntity mintActivity(WorkflowInstanceEntity instance, WorkflowStepEntity step, String queue) {
        attempts.findByWorkflowInstanceIdAndKindAndScheduledEventIdAndAttempt(
                        instance.getId(), TaskKind.ACTIVITY, step.getScheduledEventId(), step.getAttempt())
                .ifPresent(existing -> {
                    attempts.delete(existing);
                    attempts.flush();
                });
        TaskAttemptEntity row = newRow(instance.getId(), TaskKind.ACTIVITY, queue,
                step.getScheduledEventId(), step.getAttempt(), step.getName());
        log.info("activity task token minted workflowId={} step={} eventId={} attempt={} queue={}",
                instance.getId(), step.getName(), row.getScheduledEventId(), row.getAttempt(), queue);
        return attempts.save(row);
    }

    /**
     * Loads the attempt a worker named, or empty when the token is unknown.
     *
     * @param token token from a completion; null or blank is unknown
     * @return the row, or empty
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<TaskAttemptEntity> find(String token) {
        if (token == null || token.isBlank() || token.length() > 64) {
            return Optional.empty();
        }
        return attempts.findById(token);
    }

    /**
     * The workflow-task row for one attempt, minting it when a schedule
     * committed without one (a row admitted before this table existed and not
     * covered by the migration).
     *
     * @param instance execution with an outstanding workflow task
     * @return the row
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public TaskAttemptEntity workflowAttempt(WorkflowInstanceEntity instance) {
        return attempts.findByWorkflowInstanceIdAndKindAndScheduledEventIdAndAttempt(
                        instance.getId(), TaskKind.WORKFLOW,
                        instance.getWorkflowTaskScheduledEventId(), instance.getWorkflowTaskAttempt())
                .orElseGet(() -> mintWorkflow(instance));
    }

    /**
     * The activity row for one running step, minting it when missing.
     *
     * @param instance execution
     * @param step running step
     * @param queue queue to store when a row has to be minted
     * @return the row
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public TaskAttemptEntity activityAttempt(WorkflowInstanceEntity instance, WorkflowStepEntity step, String queue) {
        return attempts.findByWorkflowInstanceIdAndKindAndScheduledEventIdAndAttempt(
                        instance.getId(), TaskKind.ACTIVITY, step.getScheduledEventId(), step.getAttempt())
                .orElseGet(() -> mintActivity(instance, step, queue));
    }

    /**
     * Chooses the queue for the outstanding workflow task.
     *
     * <p>A {@link TaskRouting#PENDING} row with a sticky assignment becomes
     * {@link TaskRouting#STICKY} and gains a deadline of {@code now} plus the
     * assignment's timeout. A sticky row whose deadline is due becomes
     * {@link TaskRouting#NORMAL} and the assignment is removed. Any other row
     * is left as it is, so a fallback is not undone by a later publish.
     *
     * @param instance execution with an outstanding workflow task
     * @param now engine clock
     * @return the routed row
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public TaskAttemptEntity routeOutstanding(WorkflowInstanceEntity instance, Instant now) {
        TaskAttemptEntity row = workflowAttempt(instance);
        if (row.getRouting() == TaskRouting.PENDING) {
            WorkflowStickyEntity sticky = stickies.findById(instance.getId()).orElse(null);
            if (sticky != null && TaskQueueNames.isValid(sticky.getStickyQueue())) {
                row.setRouting(TaskRouting.STICKY);
                row.setQueueName(sticky.getStickyQueue());
                row.setScheduleToStartDeadlineAt(now.plusMillis(Math.max(sticky.getScheduleToStartMs(), 0)));
                log.info("workflow task routed sticky workflowId={} eventId={} attempt={} queue={}",
                        instance.getId(), row.getScheduledEventId(), row.getAttempt(), sticky.getStickyQueue());
            } else {
                row.setRouting(TaskRouting.NORMAL);
                row.setQueueName(row.getNormalQueue());
            }
        } else if (row.getRouting() == TaskRouting.STICKY && deadlineDue(row.getScheduleToStartDeadlineAt(), now)) {
            log.info("workflow task sticky expired workflowId={} eventId={} attempt={} queue={}",
                    instance.getId(), row.getScheduledEventId(), row.getAttempt(), row.getNormalQueue());
            forceNormal(row);
        }
        return row;
    }

    /**
     * Deletes the token so a later completion carrying it appends nothing.
     *
     * @param token token to forget; unknown tokens are ignored
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void consume(String token) {
        if (token == null) {
            return;
        }
        attempts.findById(token).ifPresent(attempts::delete);
    }

    /**
     * Deletes the activity token for one attempt, if it is still outstanding.
     *
     * <p>Used when the attempt times out, so a late result is an unknown token.
     *
     * @param workflowId execution id
     * @param scheduledEventId {@code ACTIVITY_SCHEDULED} id
     * @param attempt attempt that timed out
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void consumeActivity(UUID workflowId, long scheduledEventId, int attempt) {
        attempts.findByWorkflowInstanceIdAndKindAndScheduledEventIdAndAttempt(
                        workflowId, TaskKind.ACTIVITY, scheduledEventId, attempt)
                .ifPresent(attempts::delete);
    }

    /**
     * Deletes every outstanding token for one execution.
     *
     * <p>Phase 23 terminate. A completion that arrives later is an unknown
     * token and appends nothing. Does not append history.
     *
     * @param workflowId execution id
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void consumeAll(UUID workflowId) {
        attempts.deleteAll(attempts.findByWorkflowInstanceId(workflowId));
    }

    /**
     * Records that {@code stickyQueue} has cached history through {@code seenEventId}.
     *
     * <p>The schedule-to-start timeout is the engine's configured value, not a
     * number the worker sends. An invalid queue name is ignored.
     *
     * @param workflowId execution id
     * @param stickyQueue worker's sticky workflow queue
     * @param seenEventId last event id included in the task that worker just finished
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void assignSticky(UUID workflowId, String stickyQueue, long seenEventId) {
        if (!TaskQueueNames.isValid(stickyQueue)) {
            log.warn("sticky queue ignored workflowId={} reason=invalid_queue", workflowId);
            return;
        }
        WorkflowStickyEntity row = stickies.findById(workflowId).orElseGet(WorkflowStickyEntity::new);
        row.setWorkflowInstanceId(workflowId);
        row.setStickyQueue(stickyQueue);
        row.setSeenEventId(seenEventId);
        row.setScheduleToStartMs(stickyScheduleToStartMs);
        stickies.save(row);
        log.info("sticky assigned workflowId={} queue={} seenEventId={}", workflowId, stickyQueue, seenEventId);
    }

    /**
     * The sticky assignment, if one exists.
     *
     * @param workflowId execution id
     * @return the row, or empty when the next task goes to the normal queue
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<WorkflowStickyEntity> sticky(UUID workflowId) {
        return stickies.findById(workflowId);
    }

    /**
     * Sends {@code row} back to its normal queue and drops stickiness.
     *
     * <p>Does not delete the token and does not append history. A second call
     * is a no-op when the row is already {@link TaskRouting#NORMAL}.
     *
     * @param row outstanding workflow-task attempt
     * @return true when the row changed
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public boolean forceNormal(TaskAttemptEntity row) {
        if (row.getRouting() == TaskRouting.NORMAL && row.getQueueName().equals(row.getNormalQueue())) {
            return false;
        }
        row.setRouting(TaskRouting.NORMAL);
        row.setQueueName(row.getNormalQueue());
        row.setScheduleToStartDeadlineAt(null);
        stickies.findById(row.getWorkflowInstanceId()).ifPresent(stickies::delete);
        log.info("workflow task routed normal workflowId={} eventId={} attempt={} queue={}",
                row.getWorkflowInstanceId(), row.getScheduledEventId(), row.getAttempt(), row.getNormalQueue());
        return true;
    }

    private static TaskAttemptEntity newRow(
            UUID workflowId, TaskKind kind, String queue, long scheduledEventId, int attempt, String activityName
    ) {
        TaskAttemptEntity row = new TaskAttemptEntity();
        row.setToken(UUID.randomUUID().toString());
        row.setKind(kind);
        row.setQueueName(queue);
        row.setNormalQueue(queue);
        row.setWorkflowInstanceId(workflowId);
        row.setScheduledEventId(scheduledEventId);
        row.setAttempt(attempt);
        row.setActivityName(activityName);
        row.setRouting(TaskRouting.PENDING);
        if (kind == TaskKind.ACTIVITY) {
            row.setRouting(TaskRouting.NORMAL);
        }
        return row;
    }

    private static boolean deadlineDue(Instant deadline, Instant now) {
        return deadline != null && !deadline.isAfter(now);
    }
}
