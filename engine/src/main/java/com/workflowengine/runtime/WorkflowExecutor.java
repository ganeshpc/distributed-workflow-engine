package com.workflowengine.runtime;

import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.activity.ActivityCompletion;
import com.workflowengine.api.activity.ActivityContext;
import com.workflowengine.api.activity.ActivityTask;
import com.workflowengine.api.matching.TaskQueueNames;
import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.api.workflow.WorkflowTask;
import com.workflowengine.api.workflow.WorkflowTaskCompletion;
import com.workflowengine.application.WorkflowClosedException;
import com.workflowengine.application.WorkflowNotFoundException;
import com.workflowengine.domain.WorkflowDefinitionRegistry;
import com.workflowengine.history.NewHistoryEvent;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.matching.ActivityRetries;
import com.workflowengine.matching.ActivityRetryEntity;
import com.workflowengine.matching.ActivityRetryPhase;
import com.workflowengine.matching.HeartbeatDecision;
import com.workflowengine.matching.TaskAttemptEntity;
import com.workflowengine.matching.TaskAttempts;
import com.workflowengine.matching.TaskKind;
import com.workflowengine.matching.TaskRouting;
import com.workflowengine.matching.WorkflowStickyEntity;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.persistence.WorkflowStepEntity;
import com.workflowengine.shard.ShardNotOwnedException;
import com.workflowengine.shard.ShardOwnership;
import com.workflowengine.timer.WorkflowTimerEntity;
import com.workflowengine.timer.WorkflowTimerKey;
import com.workflowengine.timer.WorkflowTimerRepository;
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
import java.util.Optional;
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
 *   append {@code WORKFLOW_TASK_COMPLETED} and one event per new command,
 *   including a {@code MARKER_RECORDED} in that same transaction, and
 *   schedule a follow-up workflow task when results arrived that the worker did
 *   not see. A marker does not change the projection. On a mismatch, or when
 *   the worker reports {@code UNSUPPORTED_VERSION}, append
 *   {@code WORKFLOW_TASK_FAILED} and a retry {@code WORKFLOW_TASK_SCHEDULED},
 *   and nothing for the commands. The execution is not closed.</li>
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
 *   is locked first. Continue-as-new drops unfired timers and does not copy
 *   signals onto the new run.</li>
 *   <li><strong>Timer and signal</strong> (Phase 17): {@code START_TIMER}
 *   appends {@code TIMER_STARTED} and a {@code workflow_timer} row.
 *   {@link #fireTimer} appends {@code TIMER_FIRED} once and deletes that row.
 *   {@link #signal} appends {@code WORKFLOW_SIGNALED}. Either schedules a
 *   workflow task when none is outstanding. A signal to a closed run, including
 *   {@code CONTINUED_AS_NEW}, appends nothing and throws
 *   {@link WorkflowClosedException}.</li>
 * </ul>
 *
 * <p><strong>Commit-before-publish</strong>: every transaction commits before
 * any task it scheduled is published, and no transaction waits for a worker.
 * Each transaction fences the execution's stored shard (Phase 21, below) and
 * then locks the instance row with {@code SELECT ... FOR UPDATE}, so one
 * execution's history has one writer at a time, and each
 * appends at least one event, so JPA {@code @Version} increases by exactly one
 * per transaction. A discarded message appends nothing and does not change
 * {@code version}. Phase 21: the shard fence runs before that instance lock. A child or a continued run keeps its parent's shard, so
 * the fence is not {@link ShardOwnership#shardOf} of the new id. A server that
 * does not hold that shard returns without appending.
 * {@link ShardNotOwnedException} rolls the transaction back and is not retried
 * as a database failure. Task-token minting and sticky fallback run in that
 * same fenced transaction. A signal from a non-owner throws
 * {@link ShardNotOwnedException} and does not try to acquire the shard.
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
 * <p>Since Phase 15 a completion is applied only when its task token names the
 * outstanding attempt. {@link TaskAttempts} stores that token. A sticky worker
 * is recorded when the completion names a sticky queue; the next workflow task
 * is then published to that queue with only the new events. A sticky
 * schedule-to-start timeout, or a cache-miss completion, publishes the same
 * attempt to the normal queue with the full history and appends nothing.
 * Tokens are not logged. Signal payloads are not logged.
 *
 * <p>Phase 23: {@link #cancel} appends {@code WORKFLOW_CANCEL_REQUESTED} once.
 * {@link #terminate} appends {@code WORKFLOW_TERMINATED} and is the last append
 * for that execution. The terminate transaction deletes pending
 * {@code workflow_timer} rows and {@code activity_retry} rows for that run.
 * {@code CONTINUED_AS_NEW} is closed, so cancel and terminate of that run id
 * are rejected; the current run of the chain is addressed by its own id.
 * Parent close policy stays abandon: a running child is not canceled or
 * terminated, and a later child result is not appended to the closed parent.
 * {@link #heartbeat} stores progress on the retry row and does not append.
 * A retryable activity failure also does not append;
 * {@link #promoteDueActivityRetries} publishes the next attempt when the
 * engine clock says the backoff has elapsed. Heartbeats and retries use the
 * Phase 15 activity task token on both the sticky and the normal workflow-task
 * path. Phase 21: cancel and terminate fence the stored shard before the
 * closed check. A non-owner throws {@link ShardNotOwnedException} and appends
 * nothing, the same rule as {@link #signal}, and does not acquire the shard.
 * Heartbeat recording, a heartbeat timeout, and promotion of a waiting
 * {@code activity_retry} row run only inside a transaction that has fenced
 * that shard. A non-owner does not reply to the heartbeat and does not publish
 * the next attempt. Terminate fences once. A running child shares the parent's
 * shard and is not locked or written in that transaction.
 *
 * <p>Threads: {@link #run} on {@code workflow-*}; the {@code on*} methods on
 * Kafka listener threads; {@link #signal} on the HTTP request thread;
 * {@link #fireTimer} and {@link #timeoutIfDue} on the scheduler. This class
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

    /**
     * Error recorded when an activity attempt misses its heartbeat deadline.
     * Phase 23. A retryable miss does not append this until the final attempt.
     */
    public static final String HEARTBEAT_TIMEOUT_ERROR = "HEARTBEAT_TIMEOUT";

    /** Workflow-task failure cause when the worker reported that it could not decide. */
    public static final String WORKER_FAILURE = "WORKER_FAILURE";

    /**
     * Workflow-task failure cause when the recorded marker version is outside
     * the range the worker's code supports. The detail is the worker's failure
     * text, which starts with this token. The execution stays open and the task
     * is retried, so a worker that supports the version can take it. The same
     * code fails again. Same token as {@code UnsupportedWorkflowVersion.REASON}
     * in the SDK; this module does not depend on the SDK.
     */
    public static final String UNSUPPORTED_VERSION = "UNSUPPORTED_VERSION";

    private final WorkflowInstanceRepository instances;
    private final TaskPublisher publisher;
    private final TransactionTemplate tx;
    private final EntityManager entityManager;
    private final WorkflowHistory history;
    private final ShardOwnership ownership;
    private final LinkedExecutions linked;
    private final TaskAttempts taskAttempts;
    private final WorkflowDefinitionRegistry definitions;
    private final WorkflowTimerRepository timers;
    private final ActivityRetries activityRetries;
    private final Clock clock;

    /**
     * Workflow task this process last published for an execution: the scheduled
     * event id and the queue it was sent to. The periodic recovery pass skips
     * that event. A later publish to a different queue (sticky fallback) is not
     * skipped. Empty after a restart, which is what makes the first pass
     * republish every outstanding task to the queue matching state now names.
     */
    private final Map<UUID, PublishedWorkflowTask> publishedWorkflowTasks = new ConcurrentHashMap<>();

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
     * @param ownership shard lease; appends run only for the execution's stored shard
     * @param linked admits a child or a continued run inside this class's transactions
     * @param taskAttempts tokens and sticky routes, used inside this class's transactions
     * @param definitions activity task queue for a type, and the queue a new run starts on
     * @param timers durable timer rows written in the same transaction as {@code TIMER_STARTED}
     * @param activityRetries heartbeat and retry rows; not history
     * @param clock engine clock for activity, workflow-task, sticky, timer, heartbeat, and retry times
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
            ShardOwnership ownership,
            LinkedExecutions linked,
            TaskAttempts taskAttempts,
            WorkflowDefinitionRegistry definitions,
            WorkflowTimerRepository timers,
            ActivityRetries activityRetries,
            Clock clock,
            @Value("${workflow.dispatch.republish-after-ms:30000}") long republishAfterMs
    ) {
        this.instances = instances;
        this.publisher = publisher;
        this.tx = new TransactionTemplate(transactionManager);
        this.entityManager = entityManager;
        this.history = history;
        this.ownership = ownership;
        this.linked = linked;
        this.taskAttempts = taskAttempts;
        this.definitions = definitions;
        this.timers = timers;
        this.activityRetries = activityRetries;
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
        if (!prepareStored(workflowId)) {
            log.info("dispatch skipped workflowId={} reason=not_owner", workflowId);
            return;
        }
        try {
            dispatchWorkflowTask(workflowId, true);
            publishActivities(promoteDue(workflowId));
            republishDueActivities(workflowId);
        } catch (ShardNotOwnedException ex) {
            log.info("dispatch skipped workflowId={} reason=fenced detail={}", workflowId, ex.getMessage());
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
        if (!prepareStored(completion.workflowId())) {
            log.info("workflow task result skipped workflowId={} reason=not_owner", completion.workflowId());
            return;
        }
        try {
            Dispatch dispatch = tx.execute(status -> applyWorkflowTaskCompletion(completion));
            afterCommit(completion.workflowId(), dispatch);
        } catch (ShardNotOwnedException ex) {
            log.info("workflow task result fenced workflowId={} detail={}",
                    completion.workflowId(), ex.getMessage());
        }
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
        if (!prepareStored(completion.workflowId())) {
            log.info("activity result skipped workflowId={} reason=not_owner", completion.workflowId());
            return;
        }
        try {
            Dispatch dispatch = tx.execute(status -> applyActivityResult(completion));
            afterCommit(completion.workflowId(), dispatch);
        } catch (ShardNotOwnedException ex) {
            log.info("activity result fenced workflowId={} detail={}",
                    completion.workflowId(), ex.getMessage());
        }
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
        if (!prepareStored(workflowId)) {
            return;
        }
        try {
            Dispatch dispatch = tx.execute(status -> applyTimeouts(workflowId));
            afterCommit(workflowId, dispatch);
        } catch (ShardNotOwnedException ex) {
            log.info("timeout fenced workflowId={} detail={}", workflowId, ex.getMessage());
        } catch (RuntimeException ex) {
            log.error("executor infrastructure failure workflowId={} reason=timeout", workflowId, ex);
        }
        republishWorkflowTaskIfNeeded(workflowId);
    }

    /**
     * Publishes the outstanding workflow task again when its route changed
     * (sticky schedule-to-start expired) or this process has not published the
     * current route. Appends nothing.
     *
     * <p>Called on the scheduler thread. A database or broker failure is logged
     * and the next pass retries. Does not log the token.
     *
     * @param workflowId execution id
     */
    public void republishWorkflowTaskIfNeeded(UUID workflowId) {
        try {
            dispatchWorkflowTask(workflowId, true);
        } catch (RuntimeException ex) {
            log.error("executor infrastructure failure workflowId={} reason=sticky_republish", workflowId, ex);
        }
    }

    /**
     * Whether this process already published the workflow task scheduled by
     * {@code scheduledEventId}.
     *
     * <p>True for any queue. A publish to a different queue after sticky
     * fallback is decided inside {@link #dispatchWorkflowTask}, which compares
     * the queue as well.
     *
     * @param workflowId execution id
     * @param scheduledEventId {@code WORKFLOW_TASK_SCHEDULED} id
     * @return true when that event was published since this process started
     */
    public boolean workflowTaskPublished(UUID workflowId, long scheduledEventId) {
        PublishedWorkflowTask published = publishedWorkflowTasks.get(workflowId);
        return published != null && published.scheduledEventId() == scheduledEventId;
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
        if (!fenceStored(completion.workflowId())) {
            return Dispatch.NONE;
        }
        TaskAttemptEntity attempt = taskAttempts.find(completion.taskToken()).orElse(null);
        if (!workflowTokenMatches(attempt, completion)) {
            log.info("workflow task result discarded workflowId={} eventId={} attempt={} reason=token",
                    completion.workflowId(), completion.scheduledEventId(), completion.attempt());
            return Dispatch.NONE;
        }
        if (completion.cacheMiss()) {
            boolean redirected = taskAttempts.forceNormal(attempt);
            return redirected ? tasks(completion.workflowId()) : Dispatch.NONE;
        }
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
            String cause = completion.failure().startsWith(UNSUPPORTED_VERSION)
                    ? UNSUPPORTED_VERSION : WORKER_FAILURE;
            return failWorkflowTask(instance, completion, cause, completion.failure(), databaseNow);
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
        List<ActivityTask> activities = new ArrayList<>();
        List<UUID> publish = new ArrayList<>();
        for (int i = 0; i < newCommands.size(); i++) {
            WorkflowCommand command = newCommands.get(i);
            switch (command.type()) {
                case SCHEDULE_ACTIVITY -> {
                    String name = command.scheduleActivity().activityName();
                    history.append(instance, NewHistoryEvent.activityScheduled(
                            name, command.scheduleActivity().startToCloseTimeoutMillis()), databaseNow);
                    WorkflowStepEntity step = stepNamed(instance, name);
                    activityRetries.open(instance, step, command.scheduleActivity(), clock.instant());
                    activities.add(activityTaskFor(instance, step));
                    log.info("activity scheduled workflowId={} type={} step={} attempt={} status={} version={}",
                            instance.getId(), instance.getType(), name, step.getAttempt(),
                            instance.getStatus(), committedVersion(instance));
                }
                case COMPLETE_WORKFLOW -> history.append(instance,
                        NewHistoryEvent.workflowCompleted(command.completeWorkflow().resultJson()), databaseNow);
                case FAIL_WORKFLOW -> history.append(instance,
                        NewHistoryEvent.workflowFailed(command.failWorkflow().error()), databaseNow);
                case RECORD_MARKER -> history.append(instance, NewHistoryEvent.markerRecorded(
                        command.recordMarker().changeId(), command.recordMarker().version()), databaseNow);
                case START_TIMER -> appendTimer(instance, command, databaseNow);
                case CANCEL_WORKFLOW -> history.append(instance, NewHistoryEvent.workflowCanceled(), databaseNow);
                case START_CHILD_WORKFLOW -> publish.add(linked.startChild(
                        instance, command.startChild(), completion.scheduledEventId(), i, databaseNow));
                case CONTINUE_AS_NEW -> publish.add(linked.continueAsNew(
                        instance, command.continueAsNew().inputJson(), databaseNow));
            }
        }
        boolean followUp = open(instance) && hasUnseenResults(recorded, completion.scheduledEventId());
        if (followUp) {
            history.append(instance, NewHistoryEvent.workflowTaskScheduled(1), databaseNow);
            taskAttempts.mintWorkflow(instance);
            publish.add(instance.getId());
        } else {
            taskAttempts.consume(completion.taskToken());
        }
        if (!open(instance)) {
            UUID woken = linked.notifyParent(instance, locked.parent(), databaseNow);
            if (woken != null) {
                publish.add(woken);
            }
        }
        rememberSticky(instance, completion);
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
        taskAttempts.mintWorkflow(instance);
        rememberSticky(instance, completion);
        log.warn("workflow task failed workflowId={} type={} eventId={} attempt={} cause={} detail={} status={} "
                        + "version={}",
                instance.getId(), instance.getType(), completion.scheduledEventId(), completion.attempt(),
                cause, detail, instance.getStatus(), committedVersion(instance));
        return tasks(instance.getId());
    }

    /**
     * Activity-result transaction. The stored shard is fenced before the token
     * is checked, so a stolen epoch is dropped even when the token is absent.
     *
     * @param completion worker result
     * @return the workflow task to publish after commit, if one was scheduled
     */
    private Dispatch applyActivityResult(ActivityCompletion completion) {
        if (!fenceStored(completion.workflowId())) {
            return Dispatch.NONE;
        }
        TaskAttemptEntity attempt = taskAttempts.find(completion.taskToken()).orElse(null);
        if (attempt == null || attempt.getKind() != TaskKind.ACTIVITY
                || !attempt.getWorkflowInstanceId().equals(completion.workflowId())
                || attempt.getAttempt() != completion.attempt()
                || !Objects.equals(attempt.getActivityName(), completion.stepName())) {
            log.info("activity result discarded workflowId={} step={} attempt={} reason=token",
                    completion.workflowId(), completion.stepName(), completion.attempt());
            return Dispatch.NONE;
        }
        WorkflowInstanceEntity instance = lockOpen(completion.workflowId());
        if (instance == null) {
            return Dispatch.NONE;
        }
        WorkflowStepEntity step = stepNamed(instance, completion.stepName());
        if (step == null || step.getStatus() != StepStatus.RUNNING || step.getAttempt() != completion.attempt()) {
            taskAttempts.consume(completion.taskToken());
            log.info("activity result discarded workflowId={} type={} step={} attempt={} status={} version={} "
                            + "reason=not_running",
                    instance.getId(), instance.getType(), completion.stepName(), completion.attempt(),
                    step == null ? null : step.getStatus(), instance.getVersion());
            return Dispatch.NONE;
        }
        ActivityRetryEntity retry = activityRetries.find(instance, step.getScheduledEventId());
        if (retry != null && (retry.getPhase() != ActivityRetryPhase.IN_FLIGHT || retry.getAttempt() != completion.attempt())) {
            taskAttempts.consume(completion.taskToken());
            log.info("activity result discarded workflowId={} type={} step={} attempt={} status={} version={} "
                            + "reason=retry_phase",
                    instance.getId(), instance.getType(), completion.stepName(), completion.attempt(),
                    instance.getStatus(), instance.getVersion());
            return Dispatch.NONE;
        }
        Instant now = clock.instant();
        if (!completion.success() && activityRetries.scheduleRetry(
                retry, step, completion.error(), errorType(completion), now)) {
            taskAttempts.consume(completion.taskToken());
            List<ActivityTask> promoted = promoteDueLocked(instance, now);
            log.info("activity retry scheduled workflowId={} type={} step={} attempt={} status={} version={}",
                    instance.getId(), instance.getType(), step.getName(), completion.attempt(),
                    instance.getStatus(), instance.getVersion());
            return new Dispatch(promoted, List.of(), false);
        }
        Instant databaseNow = history.databaseNow();
        Integer finalAttempt = retry == null ? null : retry.getAttempt();
        NewHistoryEvent event = completion.success()
                ? NewHistoryEvent.activityCompleted(
                        step.getName(), step.getScheduledEventId(), completion.outputJson(), finalAttempt)
                : NewHistoryEvent.activityFailed(
                        step.getName(), step.getScheduledEventId(), completion.outputJson(), completion.error(), finalAttempt);
        history.append(instance, event, databaseNow);
        activityRetries.finish(retry);
        taskAttempts.consume(completion.taskToken());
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
                .filter(step -> step.getStatus() == StepStatus.RUNNING
                        && (deadlineDue(step.getDeadlineAt(), now) || deadlineDue(step.getHeartbeatDeadlineAt(), now)))
                .toList();
        boolean workflowTaskDue = instance.getWorkflowTaskScheduledEventId() != null
                && deadlineDue(instance.getWorkflowTaskDeadlineAt(), now);
        if (dueActivities.isEmpty() && !workflowTaskDue) {
            return Dispatch.NONE;
        }
        Instant databaseNow = dueActivities.isEmpty() && workflowTaskDue ? history.databaseNow() : null;
        boolean appended = false;
        List<ActivityTask> promoted = new ArrayList<>();
        for (WorkflowStepEntity step : dueActivities) {
            if (databaseNow == null) {
                databaseNow = history.databaseNow();
            }
            boolean heartbeatDue = deadlineDue(step.getHeartbeatDeadlineAt(), now);
            String error = heartbeatDue ? HEARTBEAT_TIMEOUT_ERROR : TIMED_OUT_ERROR;
            ActivityRetryEntity retry = activityRetries.find(instance, step.getScheduledEventId());
            if (activityRetries.scheduleRetry(retry, step, error, error, now)) {
                taskAttempts.consumeActivity(instance.getId(), step.getScheduledEventId(), step.getAttempt());
                log.info("activity retry scheduled workflowId={} type={} step={} attempt={} error={} status={} "
                                + "version={}",
                        instance.getId(), instance.getType(), step.getName(), step.getAttempt(), error,
                        instance.getStatus(), instance.getVersion());
                continue;
            }
            Integer attempt = retry == null ? null : retry.getAttempt();
            history.append(instance, NewHistoryEvent.activityTimedOut(
                    step.getName(), step.getScheduledEventId(), error, attempt), databaseNow);
            activityRetries.finish(retry);
            taskAttempts.consumeActivity(instance.getId(), step.getScheduledEventId(), step.getAttempt());
            appended = true;
            log.info("activity timed out workflowId={} type={} step={} attempt={} error={} status={} version={}",
                    instance.getId(), instance.getType(), step.getName(), step.getAttempt(), error,
                    instance.getStatus(), committedVersion(instance));
        }
        promoted.addAll(promoteDueLocked(instance, now));
        if (workflowTaskDue) {
            long scheduledEventId = instance.getWorkflowTaskScheduledEventId();
            int attempt = instance.getWorkflowTaskAttempt();
            history.append(instance, NewHistoryEvent.workflowTaskTimedOut(scheduledEventId, attempt), databaseNow);
            history.append(instance, NewHistoryEvent.workflowTaskScheduled(attempt + 1), databaseNow);
            taskAttempts.mintWorkflow(instance);
            log.warn("workflow task timed out workflowId={} type={} eventId={} attempt={} status={} version={}",
                    instance.getId(), instance.getType(), scheduledEventId, attempt,
                    instance.getStatus(), committedVersion(instance));
            return new Dispatch(promoted, List.of(instance.getId()), false);
        }
        if (!appended && promoted.isEmpty()) {
            return Dispatch.NONE;
        }
        List<UUID> followUps = appended && scheduleWorkflowTaskIfIdle(instance, databaseNow)
                ? List.of(instance.getId()) : List.of();
        return new Dispatch(promoted, followUps, false);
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
        taskAttempts.mintWorkflow(instance);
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
        for (ActivityTask task : dispatch.activities()) {
            try {
                publisher.publishActivityTask(task);
                log.info("activity task published workflowId={} type={} step={} attempt={} queue={} status=RUNNING",
                        task.context().workflowId(), task.context().workflowType(), task.context().stepName(),
                        task.context().attempt(), task.taskQueue());
            } catch (RuntimeException ex) {
                log.error("executor infrastructure failure workflowId={} step={} reason=activity_publish",
                        workflowId, task.context().stepName(), ex);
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
        WorkflowTask task;
        try {
            task = tx.execute(status -> buildWorkflowTask(workflowId, skipIfPublished));
        } catch (ShardNotOwnedException ex) {
            log.info("workflow task publish skipped workflowId={} reason=not_owner", workflowId);
            return;
        }
        if (task == null) {
            return;
        }
        publisher.publishWorkflowTask(task);
        publishedWorkflowTasks.put(workflowId, new PublishedWorkflowTask(task.scheduledEventId(), task.taskQueue()));
        log.info("workflow task published workflowId={} type={} eventId={} attempt={} queue={} partial={} "
                        + "historyLength={}",
                workflowId, task.workflowType(), task.scheduledEventId(), task.attempt(), task.taskQueue(),
                task.partialHistory(), task.history().size());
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
        if (!fenceStored(workflowId)) {
            return null;
        }
        WorkflowInstanceEntity instance = entityManager.find(
                WorkflowInstanceEntity.class, workflowId, LockModeType.PESSIMISTIC_WRITE);
        if (instance == null || !open(instance) || instance.getWorkflowTaskScheduledEventId() == null) {
            return null;
        }
        long scheduledEventId = instance.getWorkflowTaskScheduledEventId();
        Instant dispatchAt = instance.getWorkflowTaskDispatchAt();
        if (dispatchAt != null && dispatchAt.isAfter(clock.instant())) {
            return null;
        }
        TaskAttemptEntity row = taskAttempts.routeOutstanding(instance, clock.instant());
        PublishedWorkflowTask published = publishedWorkflowTasks.get(workflowId);
        if (skipIfPublished && published != null
                && published.scheduledEventId() == scheduledEventId
                && published.queueName().equals(row.getQueueName())) {
            return null;
        }
        List<HistoryEvent> events = history.readApi(workflowId).stream()
                .filter(event -> event.eventId() <= scheduledEventId)
                .toList();
        boolean partial = false;
        if (row.getRouting() == TaskRouting.STICKY) {
            WorkflowStickyEntity sticky = taskAttempts.sticky(instance.getId()).orElse(null);
            List<HistoryEvent> slice = sticky == null ? List.of() : events.stream()
                    .filter(event -> event.eventId() > sticky.getSeenEventId())
                    .toList();
            if (sticky != null && !slice.isEmpty() && slice.getLast().eventId() == scheduledEventId) {
                events = slice;
                partial = true;
            } else {
                taskAttempts.forceNormal(row);
            }
        }
        return new WorkflowTask(
                instance.getId(),
                instance.getType(),
                instance.getDefinitionVersion(),
                scheduledEventId,
                instance.getWorkflowTaskAttempt(),
                instance.getInputJson(),
                events,
                row.getToken(),
                row.getQueueName(),
                partial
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
        List<ActivityTask> due = tx.execute(status -> {
            if (!fenceStored(workflowId)) {
                return List.<ActivityTask>of();
            }
            WorkflowInstanceEntity instance = instances.findById(workflowId).orElse(null);
            if (instance == null || !open(instance)) {
                return List.<ActivityTask>of();
            }
            Instant now = clock.instant();
            return instance.getSteps().stream()
                    .filter(step -> activityRepublishDue(step, now))
                    .filter(step -> !activityRetries.waiting(activityRetries.find(instance, step.getScheduledEventId())))
                    .map(step -> activityTaskFor(instance, step))
                    .toList();
        });
        if (due == null) {
            return;
        }
        Instant now = clock.instant();
        Map<String, Instant> republished = activityRepublishedAt.computeIfAbsent(
                workflowId, id -> new ConcurrentHashMap<>());
        for (ActivityTask task : due) {
            String key = task.context().stepName() + ":" + task.context().attempt();
            Instant last = republished.get(key);
            if (last != null && last.plus(republishAfter).isAfter(now)) {
                continue;
            }
            publisher.publishActivityTask(task);
            republished.put(key, now);
            log.info("activity task republish workflowId={} type={} step={} attempt={} queue={} status=RUNNING",
                    task.context().workflowId(), task.context().workflowType(), task.context().stepName(),
                    task.context().attempt(), task.taskQueue());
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
                        || event.eventType() == HistoryEventType.TIMER_FIRED
                        || event.eventType() == HistoryEventType.WORKFLOW_SIGNALED
                        || event.eventType() == HistoryEventType.WORKFLOW_CANCEL_REQUESTED
                        || event.eventType() == HistoryEventType.CHILD_WORKFLOW_COMPLETED
                        || event.eventType() == HistoryEventType.CHILD_WORKFLOW_FAILED);
    }

    /**
     * Appends {@code WORKFLOW_CANCEL_REQUESTED} when the execution is open and
     * no cancel is already pending.
     *
     * <p>Called on the HTTP request thread. The first request returns true and
     * is HTTP 202. A second request while the execution is still open returns
     * false, appends nothing, and is HTTP 200. A closed execution throws
     * {@link WorkflowClosedException}. An unknown id throws
     * {@link WorkflowNotFoundException}. A workflow task is scheduled when
     * none is outstanding; otherwise that task's completion schedules the
     * follow-up, the same rule as a signal. Phase 21: the stored shard is fenced
     * before the closed check. A non-owner throws {@link ShardNotOwnedException},
     * appends nothing, and does not acquire the shard.
     *
     * @param workflowId execution id
     * @return true when this call appended the request
     * @throws ShardNotOwnedException when this process does not hold the stored shard
     */
    public boolean cancel(UUID workflowId) {
        CancelOutcome outcome = tx.execute(status -> applyCancel(workflowId));
        if (outcome == null) {
            return false;
        }
        afterCommit(workflowId, outcome.dispatch());
        return outcome.appended();
    }

    /**
     * Appends {@code WORKFLOW_TERMINATED} and closes the execution.
     *
     * <p>Called on the HTTP request thread. Workflow code does not run. The
     * same transaction drops outstanding tokens, retry rows, and timers, so a
     * later activity result, workflow-task completion, timer, or signal appends
     * nothing. A closed execution throws {@link WorkflowClosedException}. An
     * unknown id throws {@link WorkflowNotFoundException}. Phase 21: one fence
     * of the stored shard covers this append. A running child inherits that
     * shard and is not written here, so the transaction does not lock a second
     * lease. A non-owner throws {@link ShardNotOwnedException}.
     *
     * @param workflowId execution id
     * @throws ShardNotOwnedException when this process does not hold the stored shard
     */
    public void terminate(UUID workflowId) {
        Dispatch dispatch = tx.execute(status -> applyTerminate(workflowId));
        afterCommit(workflowId, dispatch);
    }

    /**
     * Records one activity heartbeat and reports whether cancellation was requested.
     *
     * <p>Called on the Kafka listener thread. Does not append history and does
     * not change {@code @Version}. An unknown token is rejected. A closed
     * execution asks the activity to stop. Phase 21: the stored shard is fenced
     * before the retry row is updated. A non-owner throws
     * {@link ShardNotOwnedException} so the listener does not publish a reply.
     *
     * @param taskToken activity task token; not logged
     * @param detailsJson progress JSON; may be null; not logged
     * @return the reply the worker waits for; never null
     * @throws ShardNotOwnedException when this process does not hold the stored shard
     */
    public HeartbeatDecision heartbeat(String taskToken, String detailsJson) {
        HeartbeatDecision decision = tx.execute(status -> applyHeartbeat(taskToken, detailsJson));
        return decision == null ? HeartbeatDecision.REJECTED : decision;
    }

    /**
     * Publishes activity attempts whose retry wait has elapsed.
     *
     * <p>Called on the scheduler thread and from {@link #run}. Appends nothing.
     * A restart of the owner publishes a row that is still
     * {@link ActivityRetryPhase#WAITING} once {@code next_attempt_at} is due,
     * and the phase change keeps a second pass from publishing it again.
     * Phase 21: a process that does not hold the stored shard leaves the row.
     *
     * @param workflowId execution id
     */
    public void promoteDueActivityRetries(UUID workflowId) {
        if (!prepareStored(workflowId)) {
            return;
        }
        try {
            publishActivities(promoteDue(workflowId));
        } catch (ShardNotOwnedException ex) {
            log.info("activity retry fenced workflowId={} detail={}", workflowId, ex.getMessage());
        } catch (RuntimeException ex) {
            log.error("executor infrastructure failure workflowId={} reason=activity_retry", workflowId, ex);
        }
    }

    /**
     * Appends {@code TIMER_STARTED} and inserts the durable timer row.
     *
     * <p>The fire time is {@link Clock#instant()} plus the command duration.
     * Must run inside the workflow-task completion transaction.
     *
     * @param instance locked projection row
     * @param command accepted {@code START_TIMER} command
     * @param databaseNow transaction time; unused by the timer row, which uses the engine clock
     */
    private void appendTimer(WorkflowInstanceEntity instance, WorkflowCommand command, Instant databaseNow) {
        String timerId = command.startTimer().timerId();
        long durationMillis = command.startTimer().durationMillis();
        Instant fireAt = clock.instant().plusMillis(durationMillis);
        WorkflowEventEntity started = history.append(instance,
                NewHistoryEvent.timerStarted(timerId, durationMillis, fireAt), databaseNow);
        WorkflowTimerEntity timer = new WorkflowTimerEntity();
        timer.setWorkflowInstanceId(instance.getId());
        timer.setStartedEventId(started.getEventId());
        timer.setTimerId(timerId);
        timer.setFireAt(fireAt);
        timers.save(timer);
        log.info("timer started workflowId={} type={} timerId={} status={} version={}",
                instance.getId(), instance.getType(), timerId, instance.getStatus(), committedVersion(instance));
    }

    /**
     * Signal transaction. The payload is stored and not logged.
     *
     * @param workflowId execution id
     * @param name signal name
     * @param payloadJson JSON body
     * @return the workflow task to publish when one was scheduled
     */
    private Dispatch applySignal(UUID workflowId, String name, String payloadJson) {
        Integer shard = storedShard(workflowId).orElse(null);
        if (shard == null) {
            throw new WorkflowNotFoundException(workflowId);
        }
        ownership.fence(shard);
        WorkflowInstanceEntity instance = entityManager.find(
                WorkflowInstanceEntity.class, workflowId, LockModeType.PESSIMISTIC_WRITE);
        if (instance == null) {
            throw new WorkflowNotFoundException(workflowId);
        }
        if (!open(instance)) {
            throw new WorkflowClosedException(workflowId);
        }
        Instant databaseNow = history.databaseNow();
        history.append(instance, NewHistoryEvent.signal(name, payloadJson), databaseNow);
        boolean scheduled = scheduleWorkflowTaskIfIdle(instance, databaseNow);
        log.info("signal accepted workflowId={} type={} name={} status={} version={}",
                instance.getId(), instance.getType(), name, instance.getStatus(), committedVersion(instance));
        return scheduled ? tasks(workflowId) : Dispatch.NONE;
    }

    /**
     * Timer-fired transaction. Deletes the row only when the event is appended.
     * A closed run, including {@code CONTINUED_AS_NEW}, drops the row and appends nothing.
     *
     * @param workflowId execution id
     * @param startedEventId {@code TIMER_STARTED} event id
     * @return the workflow task to publish when one was scheduled
     */
    private Dispatch applyTimerFired(UUID workflowId, long startedEventId) {
        if (!fenceStored(workflowId)) {
            return Dispatch.NONE;
        }
        WorkflowInstanceEntity instance = entityManager.find(
                WorkflowInstanceEntity.class, workflowId, LockModeType.PESSIMISTIC_WRITE);
        WorkflowTimerEntity timer = timers.findById(new WorkflowTimerKey(workflowId, startedEventId)).orElse(null);
        if (timer == null) {
            return Dispatch.NONE;
        }
        if (instance == null || !open(instance) || timer.getFireAt().isAfter(clock.instant())) {
            if (instance == null || !open(instance)) {
                timers.delete(timer);
            }
            return Dispatch.NONE;
        }
        Instant databaseNow = history.databaseNow();
        history.append(instance, NewHistoryEvent.timerFired(timer.getTimerId(), startedEventId), databaseNow);
        timers.delete(timer);
        boolean scheduled = scheduleWorkflowTaskIfIdle(instance, databaseNow);
        log.info("timer fired workflowId={} type={} timerId={} status={} version={}",
                instance.getId(), instance.getType(), timer.getTimerId(),
                instance.getStatus(), committedVersion(instance));
        return scheduled ? tasks(workflowId) : Dispatch.NONE;
    }

    /**
     * Appends one signal and schedules a workflow task when none is outstanding.
     *
     * <p>Called on the HTTP request thread with no open transaction. The payload
     * is not logged. A missing id throws {@link WorkflowNotFoundException}. A
     * closed execution, including {@code CONTINUED_AS_NEW}, throws
     * {@link WorkflowClosedException} and appends nothing. When a workflow task
     * is already outstanding this transaction does not schedule another one;
     * that task's completion does, because the signal's event id is after the
     * task's scheduling event.
     *
     * @param workflowId execution id
     * @param name signal name, 1..128 characters
     * @param payloadJson JSON body; not null
     * @throws ShardNotOwnedException when this process does not hold the stored shard; nothing is appended
     */
    public void signal(UUID workflowId, String name, String payloadJson) {
        Dispatch dispatch = tx.execute(status -> applySignal(workflowId, name, payloadJson));
        afterCommit(workflowId, dispatch);
    }

    /**
     * Appends {@code TIMER_FIRED} for one due timer and deletes its row.
     *
     * <p>Called on the scheduler thread. A timer that is already gone, whose
     * fire time is still ahead of the engine clock, or whose run has closed,
     * appends nothing. A closed run's row is deleted so it cannot fire later.
     * A restart calls this for the same row at most once because the delete
     * commits with the event.
     *
     * @param workflowId execution id
     * @param startedEventId {@code TIMER_STARTED} event id
     */
    public void fireTimer(UUID workflowId, long startedEventId) {
        if (!prepareStored(workflowId)) {
            return;
        }
        try {
            Dispatch dispatch = tx.execute(status -> applyTimerFired(workflowId, startedEventId));
            afterCommit(workflowId, dispatch);
        } catch (ShardNotOwnedException ex) {
            log.info("timer fenced workflowId={} detail={}", workflowId, ex.getMessage());
        } catch (RuntimeException ex) {
            log.error("executor infrastructure failure workflowId={} reason=timer", workflowId, ex);
        }
    }

    /**
     * Cancel transaction. A pending cancel appends nothing.
     *
     * @param workflowId execution id
     * @return whether an event was appended, and what to publish
     */
    private CancelOutcome applyCancel(UUID workflowId) {
        Integer shard = storedShard(workflowId).orElse(null);
        if (shard == null) {
            throw new WorkflowNotFoundException(workflowId);
        }
        ownership.fence(shard);
        WorkflowInstanceEntity instance = entityManager.find(
                WorkflowInstanceEntity.class, workflowId, LockModeType.PESSIMISTIC_WRITE);
        if (instance == null) {
            throw new WorkflowNotFoundException(workflowId);
        }
        if (!open(instance)) {
            throw new WorkflowClosedException(workflowId);
        }
        if (instance.isCancelRequested()) {
            log.info("cancel duplicate workflowId={} type={} status={} version={}",
                    instance.getId(), instance.getType(), instance.getStatus(), instance.getVersion());
            return new CancelOutcome(Dispatch.NONE, false);
        }
        Instant databaseNow = history.databaseNow();
        history.append(instance, NewHistoryEvent.cancelRequested(), databaseNow);
        boolean scheduled = scheduleWorkflowTaskIfIdle(instance, databaseNow);
        log.info("cancel accepted workflowId={} type={} status={} version={}",
                instance.getId(), instance.getType(), instance.getStatus(), committedVersion(instance));
        return new CancelOutcome(scheduled ? tasks(instance.getId()) : Dispatch.NONE, true);
    }

    /**
     * Terminate transaction. The appended event is the last one for this execution.
     *
     * @param workflowId execution id
     * @return dispatch that drops in-memory publish state; nothing new is published
     */
    private Dispatch applyTerminate(UUID workflowId) {
        Integer shard = storedShard(workflowId).orElse(null);
        if (shard == null) {
            throw new WorkflowNotFoundException(workflowId);
        }
        ownership.fence(shard);
        WorkflowInstanceEntity instance = entityManager.find(
                WorkflowInstanceEntity.class, workflowId, LockModeType.PESSIMISTIC_WRITE);
        if (instance == null) {
            throw new WorkflowNotFoundException(workflowId);
        }
        if (!open(instance)) {
            throw new WorkflowClosedException(workflowId);
        }
        Instant databaseNow = history.databaseNow();
        history.append(instance, NewHistoryEvent.workflowTerminated(), databaseNow);
        taskAttempts.consumeAll(instance.getId());
        activityRetries.deleteAll(instance);
        timers.deleteByWorkflowInstanceId(instance.getId());
        log.info("workflow terminated workflowId={} type={} status={} version={}",
                instance.getId(), instance.getType(), instance.getStatus(), committedVersion(instance));
        return new Dispatch(List.of(), List.of(), true);
    }

    /**
     * Heartbeat transaction. Does not append and does not bump {@code @Version}.
     *
     * @param taskToken activity token
     * @param detailsJson progress JSON; may be null
     * @return the reply
     */
    private HeartbeatDecision applyHeartbeat(String taskToken, String detailsJson) {
        if (detailsJson != null && detailsJson.length() > 65_536) {
            return HeartbeatDecision.REJECTED;
        }
        TaskAttemptEntity attempt = taskAttempts.find(taskToken).orElse(null);
        if (attempt == null || attempt.getKind() != TaskKind.ACTIVITY) {
            return HeartbeatDecision.REJECTED;
        }
        if (!fenceStored(attempt.getWorkflowInstanceId())) {
            return HeartbeatDecision.REJECTED;
        }
        WorkflowInstanceEntity instance = entityManager.find(
                WorkflowInstanceEntity.class, attempt.getWorkflowInstanceId(), LockModeType.PESSIMISTIC_WRITE);
        if (instance == null) {
            return HeartbeatDecision.REJECTED;
        }
        if (!open(instance)) {
            return HeartbeatDecision.CLOSED;
        }
        ActivityRetryEntity retry = activityRetries.find(instance, attempt.getScheduledEventId());
        WorkflowStepEntity step = stepNamed(instance, attempt.getActivityName());
        if (retry == null || step == null || retry.getPhase() != ActivityRetryPhase.IN_FLIGHT
                || retry.getAttempt() != attempt.getAttempt() || step.getStatus() != StepStatus.RUNNING) {
            return HeartbeatDecision.REJECTED;
        }
        activityRetries.recordHeartbeat(retry, step, detailsJson, clock.instant());
        log.info("heartbeat recorded workflowId={} type={} step={} attempt={} status={} version={}",
                instance.getId(), instance.getType(), step.getName(), attempt.getAttempt(),
                instance.getStatus(), instance.getVersion());
        return new HeartbeatDecision(true, instance.isCancelRequested());
    }

    /**
     * Promotes due retry rows for one execution. The stored shard is fenced
     * before a waiting row changes phase.
     *
     * @param workflowId execution id
     * @return tasks to publish; empty when nothing is due
     * @throws ShardNotOwnedException when this process does not hold the stored shard
     */
    private List<ActivityTask> promoteDue(UUID workflowId) {
        List<ActivityTask> tasks = tx.execute(status -> {
            WorkflowInstanceEntity instance = lockOpen(workflowId);
            if (instance == null) {
                return List.<ActivityTask>of();
            }
            return promoteDueLocked(instance, clock.instant());
        });
        return tasks == null ? List.of() : tasks;
    }

    /**
     * Promotes every waiting retry whose {@code next_attempt_at} is due.
     *
     * <p>Caller holds the instance lock and a transaction.
     *
     * @param instance locked open execution
     * @param now engine clock
     * @return tasks for the new attempts; never null
     */
    private List<ActivityTask> promoteDueLocked(WorkflowInstanceEntity instance, Instant now) {
        List<ActivityTask> tasks = new ArrayList<>();
        for (WorkflowStepEntity step : instance.getSteps()) {
            if (step.getStatus() != StepStatus.RUNNING || step.getScheduledEventId() == null) {
                continue;
            }
            ActivityRetryEntity retry = activityRetries.find(instance, step.getScheduledEventId());
            if (retry == null || retry.getPhase() != ActivityRetryPhase.WAITING) {
                continue;
            }
            if (retry.getNextAttemptAt() != null && retry.getNextAttemptAt().isAfter(now)) {
                continue;
            }
            activityRetries.promote(retry, step, now, republishAfter);
            tasks.add(activityTaskFor(instance, step));
            log.info("activity retry promoted workflowId={} type={} step={} attempt={} status={} version={}",
                    instance.getId(), instance.getType(), step.getName(), step.getAttempt(),
                    instance.getStatus(), instance.getVersion());
        }
        return tasks;
    }

    /**
     * Publishes activity tasks that a committed transaction prepared.
     *
     * @param tasks tasks; null is ignored
     */
    private void publishActivities(List<ActivityTask> tasks) {
        if (tasks == null) {
            return;
        }
        for (ActivityTask task : tasks) {
            try {
                publisher.publishActivityTask(task);
                log.info("activity task published workflowId={} type={} step={} attempt={} queue={} status=RUNNING",
                        task.context().workflowId(), task.context().workflowType(), task.context().stepName(),
                        task.context().attempt(), task.taskQueue());
            } catch (RuntimeException ex) {
                log.error("executor infrastructure failure workflowId={} step={} reason=activity_publish",
                        task.context().workflowId(), task.context().stepName(), ex);
            }
        }
    }

    /**
     * Error type the retry policy matches.
     *
     * @param completion worker result
     * @return the type, or the error text when the worker sent no type
     */
    private static String errorType(com.workflowengine.api.activity.ActivityCompletion completion) {
        if (completion.errorType() != null && !completion.errorType().isBlank()) {
            return completion.errorType();
        }
        return completion.error();
    }

    /**
     * Whether a cancel request was appended.
     *
     * @param dispatch what to publish after commit
     * @param appended true when history grew
     */
    private record CancelOutcome(Dispatch dispatch, boolean appended) {
    }

    /**
     * Shard stored on the execution. A linked run keeps its parent's shard,
     * which may not equal {@link ShardOwnership#shardOf} of its own id.
     *
     * @param workflowId execution id
     * @return empty when the id has not been admitted
     */
    private Optional<Integer> storedShard(UUID workflowId) {
        return instances.findShardIdById(workflowId);
    }

    /**
     * Whether this process may attempt an append for the stored shard.
     *
     * <p>Call with no transaction open. An unknown id is false and the caller
     * appends nothing. Does not acquire a shard this process has never held
     * and does not prefer.
     *
     * @param workflowId execution id
     * @return false when the caller must leave the execution alone
     */
    private boolean prepareStored(UUID workflowId) {
        Integer shard = storedShard(workflowId).orElse(null);
        return shard != null && ownership.prepareAppend(shard);
    }

    /**
     * Fences the execution's stored shard inside the current transaction,
     * before that transaction dirties the instance or mints a task token.
     *
     * @param workflowId execution id
     * @return false when the id is unknown, so the caller appends nothing
     * @throws ShardNotOwnedException when this process does not hold the shard
     */
    private boolean fenceStored(UUID workflowId) {
        Integer shard = storedShard(workflowId).orElse(null);
        if (shard == null) {
            return false;
        }
        ownership.fence(shard);
        return true;
    }

    /**
     * Locks {@code workflowId} and, when it has a parent, that parent too, smaller
     * id first. A child close and a parent decision then cannot deadlock.
     *
     * <p>The parent link does not change after insert, so reading it and then
     * locking in id order is safe. The stored shard is fenced before either row
     * is locked. A missing or closed execution returns null, which appends nothing.
     * Parent and child share that shard, so one fence covers a child-close write.
     *
     * @param workflowId execution whose decision is being applied
     * @return the locked rows, or null when missing or closed
     * @throws ShardNotOwnedException when this process does not hold the stored shard
     */
    private LockedExecution lockForDecision(UUID workflowId) {
        if (!fenceStored(workflowId)) {
            log.error("executor infrastructure failure workflowId={} reason=not_found", workflowId);
            return null;
        }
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
        if (!fenceStored(workflowId)) {
            log.error("executor infrastructure failure workflowId={} reason=not_found", workflowId);
            return null;
        }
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
     * same workflow input, and attaches the attempt's token and queue.
     *
     * @param instance projection row
     * @param step {@code RUNNING} row
     * @return task to publish; the token is the one just minted or the one already stored
     */
    private ActivityTask activityTaskFor(WorkflowInstanceEntity instance, WorkflowStepEntity step) {
        String queue = activityQueue(instance);
        TaskAttemptEntity row = taskAttempts.activityAttempt(instance, step, queue);
        ActivityRetryEntity retry = activityRetries.find(instance, step.getScheduledEventId());
        return new ActivityTask(row.getToken(), row.getQueueName(), new ActivityContext(
                instance.getId(),
                instance.getType(),
                instance.getDefinitionVersion(),
                step.getName(),
                step.getAttempt(),
                instance.getInputJson(),
                null,
                retry == null ? null : retry.getHeartbeatDetails()
        ));
    }

    /**
     * Activity task queue for the instance's workflow type.
     *
     * @param instance execution
     * @return queue name from the definition
     */
    private String activityQueue(WorkflowInstanceEntity instance) {
        return definitions.findByType(instance.getType())
                .map(definition -> definition.activityTaskQueue())
                .filter(TaskQueueNames::isValid)
                .orElseThrow(() -> new IllegalStateException("no activity task queue for type " + instance.getType()));
    }

    /**
     * Whether {@code attempt} is the workflow-task token the completion echoes.
     *
     * @param attempt row loaded by token; null when the token is unknown
     * @param completion worker response
     * @return true when kind, execution, event, and attempt all match
     */
    private static boolean workflowTokenMatches(TaskAttemptEntity attempt, WorkflowTaskCompletion completion) {
        return attempt != null
                && attempt.getKind() == TaskKind.WORKFLOW
                && attempt.getWorkflowInstanceId().equals(completion.workflowId())
                && attempt.getScheduledEventId() == completion.scheduledEventId()
                && attempt.getAttempt() == completion.attempt();
    }

    /**
     * Stores stickiness when the worker named a valid sticky queue.
     *
     * <p>The seen event is the scheduling event of the task just completed:
     * that is the last event the worker was given. Events appended in this
     * transaction come after it and travel on the next sticky task.
     *
     * @param instance execution the completion applied to
     * @param completion worker response
     */
    private void rememberSticky(WorkflowInstanceEntity instance, WorkflowTaskCompletion completion) {
        if (completion.stickyQueue() != null) {
            taskAttempts.assignSticky(instance.getId(), completion.stickyQueue(), completion.scheduledEventId());
        }
    }

    /**
     * Last workflow task this process published for one execution.
     *
     * @param scheduledEventId scheduling event id
     * @param queueName queue the record was sent to
     */
    private record PublishedWorkflowTask(long scheduledEventId, String queueName) {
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
    private record Dispatch(List<ActivityTask> activities, List<UUID> workflowTasks, boolean closed) {

        /** Nothing to publish. */
        static final Dispatch NONE = new Dispatch(List.of(), List.of(), false);
    }
}
