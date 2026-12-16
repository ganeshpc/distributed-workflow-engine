package com.workflowengine.runtime;

import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.activity.ActivityCompletion;
import com.workflowengine.api.activity.ActivityContext;
import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import com.workflowengine.history.NewHistoryEvent;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.persistence.WorkflowStepEntity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Engine side of the Phase 14 decision loop: records what happened in history,
 * accepts or rejects worker decisions, and publishes the resulting tasks.
 *
 * <p>The engine no longer decides which activity runs next. It schedules a
 * <strong>workflow task</strong> whenever the workflow must decide (after
 * admission, after an activity result or timeout, and after a failed or
 * timed-out workflow task), and the worker answers with commands. This class
 * owns the transactions that append history:
 *
 * <ul>
 *   <li><strong>Workflow-task completion transaction</strong>
 *   ({@link #onWorkflowTaskCompleted}): discard a stale completion; otherwise
 *   match the commands with history through {@link CommandMatcher}. On a match,
 *   append {@code WORKFLOW_TASK_COMPLETED} and one event per new command, and
 *   schedule a follow-up workflow task when results arrived that the worker did
 *   not see. On a mismatch, append {@code WORKFLOW_TASK_FAILED} and a retry
 *   {@code WORKFLOW_TASK_SCHEDULED}, and nothing for the commands.</li>
 *   <li><strong>Activity-result transaction</strong> ({@link #onActivityResult}):
 *   append {@code ACTIVITY_COMPLETED} or {@code ACTIVITY_FAILED} and schedule a
 *   workflow task when none is outstanding. A result for an attempt that is no
 *   longer {@code RUNNING} is discarded.</li>
 *   <li><strong>Timeout transaction</strong> ({@link #timeoutIfDue}): append
 *   {@code ACTIVITY_TIMED_OUT} for a due activity deadline and
 *   {@code WORKFLOW_TASK_TIMED_OUT} plus a retry for a due workflow-task
 *   deadline.</li>
 *   <li><strong>Child and continue-as-new</strong> (Phase 19): accepting
 *   {@code START_CHILD_WORKFLOW} or {@code CONTINUE_AS_NEW} admits the new run
 *   through {@link LinkedExecutions} in the same transaction. Closing a child
 *   appends the parent's result in that same transaction. The smaller run id
 *   is locked first.</li>
 * </ul>
 *
 * <p><strong>Commit-before-publish</strong>: every transaction commits before
 * any task it scheduled is published, and no transaction waits for a worker.
 * Each transaction locks the instance row with {@code SELECT ... FOR UPDATE}
 * first, so one execution's history has one writer at a time, and each
 * appends at least one event, so JPA {@code @Version} increases by exactly one
 * per transaction. A discarded message appends nothing and does not change
 * {@code version}.
 *
 * <p><strong>Leftovers</strong>: a committed but unpublished task is repaired
 * from the record. {@link #run} publishes the outstanding workflow task unless
 * this process already published that exact task, and republishes a
 * {@code RUNNING} activity at the same attempt once {@code next_attempt_at} is
 * due. After a restart the in-memory record is empty, so the recovery scanner's
 * first pass republishes every outstanding workflow task. A workflow task that
 * was published but never answered times out and is rescheduled with the next
 * attempt.
 *
 * <p>Threads: {@link #run} on {@code workflow-*}; the {@code on*} methods on
 * Kafka listener threads; {@link #timeoutIfDue} on the scheduler. This class
 * must not depend on the worker module. Failure handling: {@link #run} logs an
 * infrastructure failure with {@code workflowId} and stops. The listener
 * methods let database failures propagate so Kafka redelivers the record, and
 * the redelivery is re-checked against the committed state.
 */
@Slf4j
@Component
public class WorkflowExecutor {

    /**
     * Error recorded on {@code ACTIVITY_TIMED_OUT} and copied onto the step when
     * an activity attempt passes {@code deadline_at}. {@code attempt} is not incremented.
     */
    public static final String TIMED_OUT_ERROR = "TIMED_OUT";

    /** Workflow-task failure cause when the worker reported that it could not decide. */
    public static final String WORKER_FAILURE = "WORKER_FAILURE";

    private final WorkflowInstanceRepository instances;
    private final TaskPublisher publisher;
    private final TransactionTemplate tx;
    private final EntityManager entityManager;
    private final WorkflowHistory history;
    private final LinkedExecutions linked;
    private final Clock clock;

    /**
     * Workflow tasks this process has published, by execution: the
     * {@code WORKFLOW_TASK_SCHEDULED} id last sent. Lets the periodic recovery
     * pass skip a task that is already on the topic. Empty after a restart,
     * which is what makes the first pass republish every outstanding task.
     */
    private final Map<UUID, Long> publishedWorkflowTasks = new ConcurrentHashMap<>();

    /**
     * Last republish time of each {@code RUNNING} activity attempt this process
     * republished, keyed by execution and then {@code step:attempt}. Republishing
     * writes nothing, so {@code next_attempt_at} stays due; this map spaces the
     * republishes {@code republish-after-ms} apart instead of sending one per
     * recovery pass. Empty after a restart, so the first pass republishes
     * immediately. Dropped when the execution closes.
     */
    private final Map<UUID, Map<String, Instant>> activityRepublishedAt = new ConcurrentHashMap<>();

    private final Duration republishAfter;

    /**
     * Builds the executor. Each unit of work opens its own transaction through a
     * {@link TransactionTemplate}; there is no class-level {@code @Transactional}.
     *
     * @param instances read access to the projection for dispatch
     * @param publisher task sender, called only after the scheduling transaction commits
     * @param transactionManager source of the per-unit transactions
     * @param entityManager row lock on the instance
     * @param history appends events and applies them to the projection
     * @param linked admits a child or a continued run inside this class's transactions
     * @param clock engine clock for activity and workflow-task deadlines
     * @param republishAfterMs minimum spacing, in milliseconds, between two
     * republishes of the same activity attempt by this process; 0 or less means
     * every recovery pass may republish
     */
    public WorkflowExecutor(
            WorkflowInstanceRepository instances,
            TaskPublisher publisher,
            PlatformTransactionManager transactionManager,
            EntityManager entityManager,
            WorkflowHistory history,
            LinkedExecutions linked,
            Clock clock,
            @Value("${workflow.dispatch.republish-after-ms:30000}") long republishAfterMs
    ) {
        this.instances = instances;
        this.publisher = publisher;
        this.tx = new TransactionTemplate(transactionManager);
        this.entityManager = entityManager;
        this.history = history;
        this.linked = linked;
        this.clock = clock;
        this.republishAfter = Duration.ofMillis(Math.max(republishAfterMs, 0));
    }

    /**
     * Publishes whatever is due for {@code workflowId}: the outstanding workflow
     * task if this process has not published it yet, and any {@code RUNNING}
     * activity whose {@code next_attempt_at} is due and whose deadline is not.
     *
     * <p>Runs on a {@code workflow-*} thread, submitted by admission or by the
     * recovery scanner through {@link WorkflowDispatcher}. Appends nothing.
     *
     * @param workflowId execution id
     * @implNote Catches {@link RuntimeException}, logs ERROR with
     * {@code workflowId}, and returns. The task stays outstanding in the record,
     * so a later pass or the workflow-task timeout repairs it.
     */
    public void run(UUID workflowId) {
        try {
            dispatchWorkflowTask(workflowId, true);
            republishDueActivities(workflowId);
        } catch (RuntimeException ex) {
            log.error("executor infrastructure failure workflowId={}", workflowId, ex);
        }
    }

    /**
     * Applies one workflow-task completion, then publishes the tasks it scheduled.
     *
     * <p>Called on the Kafka listener thread with no open transaction. Database
     * failures propagate so the record is redelivered.
     *
     * @param completion decoded worker response; not null
     */
    public void onWorkflowTaskCompleted(WorkflowTaskCompletion completion) {
        Dispatch dispatch = tx.execute(status -> applyWorkflowTaskCompletion(completion));
        afterCommit(completion.workflowId(), dispatch);
    }

    /**
     * Records one activity result, then publishes the workflow task it scheduled.
     *
     * <p>Called on the Kafka listener thread with no open transaction. Database
     * failures propagate so the record is redelivered.
     *
     * @param completion decoded worker result; not null
     */
    public void onActivityResult(ActivityCompletion completion) {
        Dispatch dispatch = tx.execute(status -> applyActivityResult(completion));
        afterCommit(completion.workflowId(), dispatch);
    }

    /**
     * Records due activity and workflow-task timeouts for one execution, then
     * publishes the workflow task that follows.
     *
     * <p>Called on the scheduler thread with no open transaction. The activity
     * is not invoked and its {@code attempt} is not incremented. A result that
     * arrives after the timeout committed is discarded.
     *
     * @param workflowId execution id
     * @implNote Logs and returns on an infrastructure failure; the next poll retries.
     */
    public void timeoutIfDue(UUID workflowId) {
        try {
            Dispatch dispatch = tx.execute(status -> applyTimeouts(workflowId));
            afterCommit(workflowId, dispatch);
        } catch (RuntimeException ex) {
            log.error("executor infrastructure failure workflowId={} reason=timeout", workflowId, ex);
        }
    }

    /**
     * Whether this process already published the workflow task scheduled by
     * {@code scheduledEventId}.
     *
     * @param workflowId execution id
     * @param scheduledEventId {@code WORKFLOW_TASK_SCHEDULED} id
     * @return true when that exact task was published since this process started
     */
    public boolean workflowTaskPublished(UUID workflowId, long scheduledEventId) {
        return Objects.equals(publishedWorkflowTasks.get(workflowId), scheduledEventId);
    }

    /**
     * True when {@code deadline} is non-null and not after {@code now}.
     *
     * @param deadline an engine-clock deadline; may be null
     * @param now engine clock instant
     * @return whether the deadline has passed; null never passes
     */
    static boolean deadlineDue(Instant deadline, Instant now) {
        return deadline != null && !deadline.isAfter(now);
    }

    /**
     * Workflow-task completion transaction.
     *
     * @param completion worker response
     * @return tasks to publish after commit; never null
     */
    private Dispatch applyWorkflowTaskCompletion(WorkflowTaskCompletion completion) {
        LockedExecution locked = lockForDecision(completion.workflowId());
        if (locked == null) {
            return Dispatch.NONE;
        }
        WorkflowInstanceEntity instance = locked.self();
        if (!Objects.equals(instance.getWorkflowTaskScheduledEventId(), completion.scheduledEventId())
                || instance.getWorkflowTaskAttempt() != completion.attempt()) {
            log.info("workflow task result discarded workflowId={} type={} eventId={} attempt={} status={} "
                            + "version={} reason=not_outstanding",
                    instance.getId(), instance.getType(), completion.scheduledEventId(), completion.attempt(),
                    instance.getStatus(), instance.getVersion());
            return Dispatch.NONE;
        }
        List<HistoryEvent> recorded = history.readApi(instance.getId());
        Instant databaseNow = history.databaseNow();

        if (completion.failure() != null) {
            return failWorkflowTask(instance, completion, WORKER_FAILURE, completion.failure(), databaseNow);
        }
        CommandMatcher.Outcome outcome = CommandMatcher.match(recorded, completion.commands());
        if (outcome instanceof CommandMatcher.Rejected rejected) {
            return failWorkflowTask(instance, completion, rejected.cause(), rejected.detail(), databaseNow);
        }
        List<WorkflowCommand> newCommands = ((CommandMatcher.Accepted) outcome).newCommands();
        for (WorkflowCommand command : newCommands) {
            String reason = linked.rejectReason(command);
            if (reason != null) {
                return failWorkflowTask(instance, completion, CommandMatcher.BAD_COMMAND, reason, databaseNow);
            }
        }

        history.append(instance,
                NewHistoryEvent.workflowTaskCompleted(completion.scheduledEventId(), completion.attempt()),
                databaseNow);
        List<ActivityContext> activities = new ArrayList<>();
        List<UUID> publish = new ArrayList<>();
        for (int i = 0; i < newCommands.size(); i++) {
            WorkflowCommand command = newCommands.get(i);
            switch (command.type()) {
                case SCHEDULE_ACTIVITY -> {
                    String name = command.scheduleActivity().activityName();
                    history.append(instance, NewHistoryEvent.activityScheduled(
                            name, command.scheduleActivity().startToCloseTimeoutMillis()), databaseNow);
                    WorkflowStepEntity step = stepNamed(instance, name);
                    activities.add(contextFor(instance, step));
                    log.info("activity scheduled workflowId={} type={} step={} attempt={} status={} version={}",
                            instance.getId(), instance.getType(), name, step.getAttempt(),
                            instance.getStatus(), committedVersion(instance));
                }
                case COMPLETE_WORKFLOW -> history.append(instance,
                        NewHistoryEvent.workflowCompleted(command.completeWorkflow().resultJson()), databaseNow);
                case FAIL_WORKFLOW -> history.append(instance,
                        NewHistoryEvent.workflowFailed(command.failWorkflow().error()), databaseNow);
                case START_CHILD_WORKFLOW -> publish.add(linked.startChild(
                        instance, command.startChild(), completion.scheduledEventId(), i, databaseNow));
                case CONTINUE_AS_NEW -> publish.add(linked.continueAsNew(
                        instance, command.continueAsNew().inputJson(), databaseNow));
            }
        }
        boolean followUp = open(instance) && hasUnseenResults(recorded, completion.scheduledEventId());
        if (followUp) {
            history.append(instance, NewHistoryEvent.workflowTaskScheduled(1), databaseNow);
            publish.add(instance.getId());
        }
        if (!open(instance)) {
            UUID woken = linked.notifyParent(instance, locked.parent(), databaseNow);
            if (woken != null) {
                publish.add(woken);
            }
        }
        log.info("workflow task completed workflowId={} type={} eventId={} attempt={} newCommands={} status={} "
                        + "version={}",
                instance.getId(), instance.getType(), completion.scheduledEventId(), completion.attempt(),
                newCommands.size(), instance.getStatus(), committedVersion(instance));
        logIfClosed(instance);
        return new Dispatch(activities, publish, !open(instance));
    }

    /**
     * Appends {@code WORKFLOW_TASK_FAILED} and a retry with the next attempt.
     * No command from the failed task is appended.
     *
     * @param instance locked projection row
     * @param completion the failed task's response
     * @param cause failure cause recorded as the event error
     * @param detail explanation recorded as the event detail
     * @param databaseNow transaction time
     * @return dispatch of the retry
     */
    private Dispatch failWorkflowTask(
            WorkflowInstanceEntity instance,
            WorkflowTaskCompletion completion,
            String cause,
            String detail,
            Instant databaseNow
    ) {
        history.append(instance, NewHistoryEvent.workflowTaskFailed(
                completion.scheduledEventId(), completion.attempt(), cause, detail), databaseNow);
        history.append(instance, NewHistoryEvent.workflowTaskScheduled(completion.attempt() + 1), databaseNow);
        log.warn("workflow task failed workflowId={} type={} eventId={} attempt={} cause={} detail={} status={} "
                        + "version={}",
                instance.getId(), instance.getType(), completion.scheduledEventId(), completion.attempt(),
                cause, detail, instance.getStatus(), committedVersion(instance));
        return tasks(instance.getId());
    }

    /**
     * Activity-result transaction.
     *
     * @param completion worker result
     * @return the workflow task to publish after commit, if one was scheduled
     */
    private Dispatch applyActivityResult(ActivityCompletion completion) {
        WorkflowInstanceEntity instance = lockOpen(completion.workflowId());
        if (instance == null) {
            return Dispatch.NONE;
        }
        WorkflowStepEntity step = stepNamed(instance, completion.stepName());
        if (step == null || step.getStatus() != StepStatus.RUNNING || step.getAttempt() != completion.attempt()) {
            log.info("activity result discarded workflowId={} type={} step={} attempt={} status={} version={} "
                            + "reason=not_running",
                    instance.getId(), instance.getType(), completion.stepName(), completion.attempt(),
                    step == null ? null : step.getStatus(), instance.getVersion());
            return Dispatch.NONE;
        }
        Instant databaseNow = history.databaseNow();
        NewHistoryEvent event = completion.success()
                ? NewHistoryEvent.activityCompleted(step.getName(), step.getScheduledEventId(), completion.outputJson())
                : NewHistoryEvent.activityFailed(
                        step.getName(), step.getScheduledEventId(), completion.outputJson(), completion.error());
        history.append(instance, event, databaseNow);
        boolean scheduled = scheduleWorkflowTaskIfIdle(instance, databaseNow);
        log.info("activity {} workflowId={} type={} step={} attempt={} status={} version={}",
                completion.success() ? "completed" : "failed", instance.getId(), instance.getType(),
                step.getName(), step.getAttempt(), instance.getStatus(), committedVersion(instance));
        return scheduled ? tasks(instance.getId()) : Dispatch.NONE;
    }

    /**
     * Timeout transaction: activity deadlines first, then the workflow-task deadline.
     *
     * @param workflowId execution id
     * @return the workflow task to publish after commit, if one was scheduled
     */
    private Dispatch applyTimeouts(UUID workflowId) {
        WorkflowInstanceEntity instance = lockOpen(workflowId);
        if (instance == null) {
            return Dispatch.NONE;
        }
        Instant now = clock.instant();
        List<WorkflowStepEntity> dueActivities = instance.getSteps().stream()
                .filter(step -> step.getStatus() == StepStatus.RUNNING && deadlineDue(step.getDeadlineAt(), now))
                .toList();
        boolean workflowTaskDue = instance.getWorkflowTaskScheduledEventId() != null
                && deadlineDue(instance.getWorkflowTaskDeadlineAt(), now);
        if (dueActivities.isEmpty() && !workflowTaskDue) {
            return Dispatch.NONE;
        }
        Instant databaseNow = history.databaseNow();
        for (WorkflowStepEntity step : dueActivities) {
            history.append(instance, NewHistoryEvent.activityTimedOut(
                    step.getName(), step.getScheduledEventId(), TIMED_OUT_ERROR), databaseNow);
            log.info("activity timed out workflowId={} type={} step={} attempt={} status={} version={}",
                    instance.getId(), instance.getType(), step.getName(), step.getAttempt(),
                    instance.getStatus(), committedVersion(instance));
        }
        if (workflowTaskDue) {
            long scheduledEventId = instance.getWorkflowTaskScheduledEventId();
            int attempt = instance.getWorkflowTaskAttempt();
            history.append(instance, NewHistoryEvent.workflowTaskTimedOut(scheduledEventId, attempt), databaseNow);
            history.append(instance, NewHistoryEvent.workflowTaskScheduled(attempt + 1), databaseNow);
            log.warn("workflow task timed out workflowId={} type={} eventId={} attempt={} status={} version={}",
                    instance.getId(), instance.getType(), scheduledEventId, attempt,
                    instance.getStatus(), committedVersion(instance));
            return tasks(instance.getId());
        }
        return scheduleWorkflowTaskIfIdle(instance, databaseNow) ? tasks(instance.getId()) : Dispatch.NONE;
    }

    /**
     * Appends a new workflow task (attempt 1) when none is outstanding. When one
     * is outstanding, the completion of that task schedules the follow-up.
     *
     * @param instance locked, open projection row
     * @param databaseNow transaction time
     * @return true when a workflow task was scheduled
     */
    private boolean scheduleWorkflowTaskIfIdle(WorkflowInstanceEntity instance, Instant databaseNow) {
        if (instance.getWorkflowTaskScheduledEventId() != null) {
            return false;
        }
        history.append(instance, NewHistoryEvent.workflowTaskScheduled(1), databaseNow);
        return true;
    }

    /**
     * Publishes what a committed transaction scheduled. A failed publish is
     * logged; the record keeps the task outstanding for the recovery scanner.
     *
     * @param workflowId execution id
     * @param dispatch what to publish; may be null
     */
    private void afterCommit(UUID workflowId, Dispatch dispatch) {
        if (dispatch == null) {
            return;
        }
        if (dispatch.closed()) {
            publishedWorkflowTasks.remove(workflowId);
            activityRepublishedAt.remove(workflowId);
        }
        for (ActivityContext task : dispatch.activities()) {
            try {
                publisher.publishActivityTask(task);
                log.info("activity task published workflowId={} type={} step={} attempt={} status=RUNNING",
                        task.workflowId(), task.workflowType(), task.stepName(), task.attempt());
            } catch (RuntimeException ex) {
                log.error("executor infrastructure failure workflowId={} step={} reason=activity_publish",
                        workflowId, task.stepName(), ex);
            }
        }
        for (UUID id : dispatch.workflowTasks()) {
            try {
                dispatchWorkflowTask(id, false);
            } catch (RuntimeException ex) {
                log.error("executor infrastructure failure workflowId={} reason=workflow_task_publish",
                        id, ex);
            }
        }
    }

    /**
     * Builds the outstanding workflow task from history and publishes it, when
     * its dispatch time has come.
     *
     * @param workflowId execution id
     * @param skipIfPublished true to skip a task this process already published
     */
    private void dispatchWorkflowTask(UUID workflowId, boolean skipIfPublished) {
        WorkflowTask task = tx.execute(status -> buildWorkflowTask(workflowId, skipIfPublished));
        if (task == null) {
            return;
        }
        publisher.publishWorkflowTask(task);
        publishedWorkflowTasks.put(workflowId, task.scheduledEventId());
        log.info("workflow task published workflowId={} type={} eventId={} attempt={} historyLength={}",
                workflowId, task.workflowType(), task.scheduledEventId(), task.attempt(), task.history().size());
    }

    /**
     * Read-only: the outstanding workflow task with history up to its
     * scheduling event, or null when there is none, it is not due, or this
     * process already published it and {@code skipIfPublished} is set.
     *
     * @param workflowId execution id
     * @param skipIfPublished whether an already-published task is skipped
     * @return task to publish, or null
     */
    private WorkflowTask buildWorkflowTask(UUID workflowId, boolean skipIfPublished) {
        WorkflowInstanceEntity instance = instances.findById(workflowId).orElse(null);
        if (instance == null || !open(instance) || instance.getWorkflowTaskScheduledEventId() == null) {
            return null;
        }
        long scheduledEventId = instance.getWorkflowTaskScheduledEventId();
        if (skipIfPublished && workflowTaskPublished(workflowId, scheduledEventId)) {
            return null;
        }
        Instant dispatchAt = instance.getWorkflowTaskDispatchAt();
        if (dispatchAt != null && dispatchAt.isAfter(clock.instant())) {
            return null;
        }
        List<HistoryEvent> events = history.readApi(workflowId).stream()
                .filter(event -> event.eventId() <= scheduledEventId)
                .toList();
        return new WorkflowTask(
                instance.getId(),
                instance.getType(),
                instance.getDefinitionVersion(),
                scheduledEventId,
                instance.getWorkflowTaskAttempt(),
                instance.getInputJson(),
                events
        );
    }

    /**
     * Republishes {@code RUNNING} activities whose republish time is due and
     * whose deadline is not, at the same attempt, at most once per
     * {@code republish-after-ms} per attempt. Writes nothing.
     *
     * @param workflowId execution id
     */
    private void republishDueActivities(UUID workflowId) {
        List<ActivityContext> due = tx.execute(status -> {
            WorkflowInstanceEntity instance = instances.findById(workflowId).orElse(null);
            if (instance == null || !open(instance)) {
                return List.<ActivityContext>of();
            }
            Instant now = clock.instant();
            return instance.getSteps().stream()
                    .filter(step -> activityRepublishDue(step, now))
                    .map(step -> contextFor(instance, step))
                    .toList();
        });
        Instant now = clock.instant();
        Map<String, Instant> republished = activityRepublishedAt.computeIfAbsent(
                workflowId, id -> new ConcurrentHashMap<>());
        for (ActivityContext task : due) {
            String key = task.stepName() + ":" + task.attempt();
            Instant last = republished.get(key);
            if (last != null && last.plus(republishAfter).isAfter(now)) {
                continue;
            }
            publisher.publishActivityTask(task);
            republished.put(key, now);
            log.info("activity task republish workflowId={} type={} step={} attempt={} status=RUNNING",
                    task.workflowId(), task.workflowType(), task.stepName(), task.attempt());
        }
    }

    /**
     * Whether a step is a {@code RUNNING} attempt inside its deadline whose
     * {@code next_attempt_at} is null or due.
     *
     * @param step projection row
     * @param now engine clock instant
     * @return true when the recovery path may republish it
     */
    static boolean activityRepublishDue(WorkflowStepEntity step, Instant now) {
        if (step.getStatus() != StepStatus.RUNNING || deadlineDue(step.getDeadlineAt(), now)) {
            return false;
        }
        Instant next = step.getNextAttemptAt();
        return next == null || !next.isAfter(now);
    }

    /**
     * Whether history holds an activity result or timeout after the workflow
     * task's scheduling event; the worker did not see those.
     *
     * @param recorded history read at the start of the transaction
     * @param scheduledEventId the completed task's scheduling event id
     * @return true when a follow-up workflow task is needed
     */
    private static boolean hasUnseenResults(List<HistoryEvent> recorded, long scheduledEventId) {
        return recorded.stream()
                .filter(event -> event.eventId() > scheduledEventId)
                .anyMatch(event -> event.eventType() == HistoryEventType.ACTIVITY_COMPLETED
                        || event.eventType() == HistoryEventType.ACTIVITY_FAILED
                        || event.eventType() == HistoryEventType.ACTIVITY_TIMED_OUT
                        || event.eventType() == HistoryEventType.CHILD_WORKFLOW_COMPLETED
                        || event.eventType() == HistoryEventType.CHILD_WORKFLOW_FAILED);
    }

    /**
     * Locks {@code workflowId} and, when it has a parent, that parent too, smaller
     * id first. A child close and a parent decision then cannot deadlock.
     *
     * <p>The parent link does not change after insert, so reading it and then
     * locking in id order is safe. A missing or closed execution locks nothing
     * further and returns null, which appends nothing.
     *
     * @param workflowId execution whose decision is being applied
     * @return the locked rows, or null when missing or closed
     */
    private LockedExecution lockForDecision(UUID workflowId) {
        WorkflowInstanceEntity self = entityManager.find(WorkflowInstanceEntity.class, workflowId);
        if (self == null) {
            log.error("executor infrastructure failure workflowId={} reason=not_found", workflowId);
            return null;
        }
        UUID parentId = self.getParentWorkflowId();
        WorkflowInstanceEntity parent = null;
        if (parentId != null && parentId.compareTo(workflowId) < 0) {
            parent = entityManager.find(
                    WorkflowInstanceEntity.class, parentId, LockModeType.PESSIMISTIC_WRITE);
        }
        entityManager.lock(self, LockModeType.PESSIMISTIC_WRITE);
        if (parentId != null && parent == null) {
            parent = entityManager.find(
                    WorkflowInstanceEntity.class, parentId, LockModeType.PESSIMISTIC_WRITE);
        }
        if (!open(self)) {
            log.info("write skipped workflowId={} type={} status={} version={} reason=closed",
                    workflowId, self.getType(), self.getStatus(), self.getVersion());
            return null;
        }
        return new LockedExecution(self, parent);
    }

    /**
     * Locks the instance row for the rest of the transaction and returns it if
     * the execution is still open.
     *
     * @param workflowId execution id
     * @return locked projection row, or null when missing or closed
     */
    private WorkflowInstanceEntity lockOpen(UUID workflowId) {
        WorkflowInstanceEntity instance = entityManager.find(
                WorkflowInstanceEntity.class, workflowId, LockModeType.PESSIMISTIC_WRITE);
        if (instance == null) {
            log.error("executor infrastructure failure workflowId={} reason=not_found", workflowId);
            return null;
        }
        if (!open(instance)) {
            log.info("write skipped workflowId={} type={} status={} version={} reason=closed",
                    workflowId, instance.getType(), instance.getStatus(), instance.getVersion());
            return null;
        }
        return instance;
    }

    /**
     * The {@code version} this transaction will commit, for logs written before commit.
     *
     * <p>Every append transaction changes {@code last_event_id}, so JPA
     * {@code @Version} increases by exactly one at flush. The managed entity still
     * holds the old value until then; logging it would report one less than the
     * row that is committed.
     *
     * @param instance locked row that has had at least one event appended in this transaction
     * @return the version after commit
     */
    private static int committedVersion(WorkflowInstanceEntity instance) {
        return instance.getVersion() + 1;
    }

    private static boolean open(WorkflowInstanceEntity instance) {
        WorkflowStatus status = instance.getStatus();
        return status == WorkflowStatus.PENDING
                || status == WorkflowStatus.RUNNING
                || status == WorkflowStatus.COMPENSATING;
    }

    private static void logIfClosed(WorkflowInstanceEntity instance) {
        if (!open(instance)) {
            log.info("workflow closed workflowId={} type={} step={} status={} version={}",
                    instance.getId(), instance.getType(), instance.getCurrentStep(),
                    instance.getStatus(), committedVersion(instance));
        }
    }

    private static WorkflowStepEntity stepNamed(WorkflowInstanceEntity instance, String name) {
        return instance.getSteps().stream()
                .filter(step -> step.getName().equals(name))
                .findFirst()
                .orElse(null);
    }

    /**
     * Builds the activity task from the instance row so every activity sees the
     * same workflow input.
     *
     * @param instance projection row
     * @param step {@code RUNNING} row
     * @return context with null step input
     */
    private static ActivityContext contextFor(WorkflowInstanceEntity instance, WorkflowStepEntity step) {
        return new ActivityContext(
                instance.getId(),
                instance.getType(),
                instance.getDefinitionVersion(),
                step.getName(),
                step.getAttempt(),
                instance.getInputJson(),
                null
        );
    }

    /**
     * A workflow task for {@code workflowId}, and no activity tasks.
     *
     * @param workflowId execution whose outstanding task should be published
     * @return dispatch of that one task
     */
    private static Dispatch tasks(UUID workflowId) {
        return new Dispatch(List.of(), List.of(workflowId), false);
    }

    /**
     * The execution locked for a decision, plus its parent when it has one.
     *
     * @param self the execution the completion named; locked
     * @param parent its parent, locked, or null when this run is not a child
     */
    private record LockedExecution(WorkflowInstanceEntity self, WorkflowInstanceEntity parent) {
    }

    /**
     * What a committed transaction asks to publish.
     *
     * @param activities activity tasks for newly scheduled activities
     * @param workflowTasks executions whose outstanding workflow task should be published
     * @param closed whether {@code workflowId} passed to {@link #afterCommit} closed
     */
    private record Dispatch(List<ActivityContext> activities, List<UUID> workflowTasks, boolean closed) {

        /** Nothing to publish. */
        static final Dispatch NONE = new Dispatch(List.of(), List.of(), false);
    }
}
