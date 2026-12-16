package com.workflowengine.history;

import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.domain.WorkflowDefinition;
import com.workflowengine.domain.WorkflowDefinitionRegistry;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowStepEntity;
import jakarta.persistence.EntityManager;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Applies one history event to the {@code workflow_instance} and
 * {@code workflow_step} rows.
 *
 * <p>The <strong>projection</strong> is those rows. Since Phase 14 they are a
 * function of the history: every change to them happens here, called by
 * {@link WorkflowHistory#append} in the same transaction that appends the
 * event. {@code GET /api/v1/workflows/{id}} reads the projection; nothing that
 * decides the workflow reads it. The rules:
 *
 * <ul>
 *   <li>{@code WORKFLOW_TASK_SCHEDULED} sets the outstanding workflow task, its
 *   attempt, its dispatch time (now, or now plus retry backoff for attempt 2 and
 *   later), and its deadline (dispatch time plus the workflow-task timeout).
 *   {@code WORKFLOW_TASK_COMPLETED}, {@code _FAILED}, and {@code _TIMED_OUT}
 *   clear it. The first accepted workflow task moves a {@code PENDING} instance
 *   to {@code RUNNING} in that same completion, including when the task schedules
 *   no activity. A failed or timed-out task leaves {@code PENDING}.</li>
 *   <li>{@code ACTIVITY_SCHEDULED} moves the activity's row to {@code RUNNING}
 *   with {@code attempt = 1}, or inserts a row at the next position when the
 *   layout does not name the activity. It stamps {@code started_at}, sets
 *   {@code deadline_at} from the command timeout and {@code next_attempt_at}
 *   from the republish delay, and points {@code current_step} at the activity.
 *   A compensation moves the instance to {@code COMPENSATING}. A forward activity
 *   leaves {@code RUNNING} in place when the task completion already set it.</li>
 *   <li>{@code ACTIVITY_COMPLETED} sets the row {@code COMPLETED} with its
 *   output. A completed compensation marks the forward row it undoes
 *   {@code COMPENSATED}. {@code ACTIVITY_FAILED} and {@code ACTIVITY_TIMED_OUT}
 *   set the row {@code FAILED} with the error. The instance status does not
 *   change: what happens next is the workflow's decision.</li>
 *   <li>{@code MARKER_RECORDED}, {@code TIMER_STARTED}, {@code TIMER_FIRED}, and
 *   {@code WORKFLOW_SIGNALED} change nothing on the projection. The timer id,
 *   fire time, signal name, and marker change id stay on the event row. No step
 *   is inserted and the instance status stays.</li>
 *   <li>{@code WORKFLOW_COMPLETED} sets the instance {@code COMPLETED} and copies
 *   the result into {@code output_json}. {@code WORKFLOW_FAILED} sets the
 *   instance {@code FAILED}, or {@code COMPENSATED} when the execution scheduled
 *   at least one compensation and every compensation row is {@code COMPLETED};
 *   {@code output_json} is null and {@code error} is the command's error.</li>
 *   <li>Phase 19: {@code WORKFLOW_ADMITTED} copies a parent and a continued-from
 *   run onto the row when the event carries them. {@code WORKFLOW_CONTINUED_AS_NEW}
 *   sets {@code CONTINUED_AS_NEW}, stores the next run id, and clears the
 *   outstanding task. Child result events do not change the parent's status.
 *   A child start does not by itself move {@code PENDING} to {@code RUNNING};
 *   that fold already happened on {@code WORKFLOW_TASK_COMPLETED} in the same
 *   transaction.</li>
 *   <li>Phase 23: {@code WORKFLOW_CANCEL_REQUESTED} sets {@code cancel_requested}.
 *   {@code WORKFLOW_CANCELED} sets {@code CANCELED}. {@code WORKFLOW_TERMINATED}
 *   sets {@code TERMINATED}, clears the workflow task, and marks {@code RUNNING}
 *   steps {@code FAILED} with error {@code TERMINATED}. A running child is not
 *   changed.</li>
 * </ul>
 *
 * <p>Concurrency: callers hold the instance row lock
 * ({@code SELECT ... FOR UPDATE}) for the whole transaction, so one execution's
 * events are applied by one thread at a time. Spring singleton; holds no
 * per-execution state.
 *
 * <p>Failure handling: an activity event for an activity with no row throws
 * {@link IllegalStateException}, which rolls back the append. That indicates a
 * bug, not a workflow failure.
 */
@Component
public class WorkflowProjection {

    private final WorkflowDefinitionRegistry definitions;
    private final EntityManager entityManager;
    private final Clock clock;
    private final Duration republishAfter;
    private final Duration workflowTaskTimeout;
    private final Duration retryInitialBackoff;
    private final Duration retryMaxBackoff;

    /**
     * Builds the projection.
     *
     * @param definitions registry used to recognize compensation activities
     * @param entityManager persists inserted compensation rows
     * @param clock engine clock for {@code deadline_at}, {@code next_attempt_at},
     * and the workflow-task dispatch time and deadline
     * @param republishAfterMs delay before the recovery scanner may republish a
     * {@code RUNNING} activity; zero means immediately
     * @param workflowTaskTimeoutMs how long one workflow task may stay outstanding
     * after its dispatch time before it times out
     * @param retryInitialBackoffMs dispatch delay for the first retry (attempt 2)
     * of a failed or timed-out workflow task; doubles per attempt
     * @param retryMaxBackoffMs cap on that delay
     */
    public WorkflowProjection(
            WorkflowDefinitionRegistry definitions,
            EntityManager entityManager,
            Clock clock,
            @Value("${workflow.dispatch.republish-after-ms:30000}") long republishAfterMs,
            @Value("${workflow.workflow-task.timeout-ms:10000}") long workflowTaskTimeoutMs,
            @Value("${workflow.workflow-task.retry-initial-backoff-ms:1000}") long retryInitialBackoffMs,
            @Value("${workflow.workflow-task.retry-max-backoff-ms:60000}") long retryMaxBackoffMs
    ) {
        this.definitions = definitions;
        this.entityManager = entityManager;
        this.clock = clock;
        this.republishAfter = Duration.ofMillis(Math.max(republishAfterMs, 0));
        this.workflowTaskTimeout = Duration.ofMillis(Math.max(workflowTaskTimeoutMs, 0));
        this.retryInitialBackoff = Duration.ofMillis(Math.max(retryInitialBackoffMs, 0));
        this.retryMaxBackoff = Duration.ofMillis(Math.max(retryMaxBackoffMs, 0));
    }

    /**
     * Applies {@code event} to the projection rows of {@code instance}.
     *
     * <p>Must run inside the appending transaction, after
     * {@link WorkflowHistory#append} assigned {@code eventId}.
     *
     * @param instance projection row, locked by the caller, with steps loadable
     * @param event draft being appended
     * @param eventId id assigned to the event
     * @param databaseNow PostgreSQL {@code now()} for this transaction; used for
     * {@code started_at} and {@code completed_at}; may be null only for events
     * that stamp neither
     * @return the step row the event touched, or null for an instance-level event
     * @throws IllegalStateException if an activity result names an activity with no row
     */
    public WorkflowStepEntity apply(
            WorkflowInstanceEntity instance,
            NewHistoryEvent event,
            long eventId,
            Instant databaseNow
    ) {
        return switch (event.type()) {
            case WORKFLOW_ADMITTED -> {
                if (event.parentWorkflowId() != null) {
                    instance.setParentWorkflowId(event.parentWorkflowId());
                }
                if (event.relatedWorkflowId() != null) {
                    instance.setContinuedFromWorkflowId(event.relatedWorkflowId());
                }
                yield null;
            }
            case WORKFLOW_TASK_SCHEDULED -> {
                scheduleWorkflowTask(instance, eventId, event.attempt());
                yield null;
            }
            case WORKFLOW_TASK_COMPLETED -> {
                clearWorkflowTask(instance);
                if (instance.getStatus() == WorkflowStatus.PENDING) {
                    instance.setStatus(WorkflowStatus.RUNNING);
                }
                yield null;
            }
            case WORKFLOW_TASK_FAILED, WORKFLOW_TASK_TIMED_OUT -> {
                clearWorkflowTask(instance);
                yield null;
            }
            case ACTIVITY_SCHEDULED -> scheduleActivity(instance, event, eventId, databaseNow);
            case ACTIVITY_COMPLETED -> completeActivity(instance, event, databaseNow);
            case ACTIVITY_FAILED, ACTIVITY_TIMED_OUT -> failActivity(instance, event, databaseNow);
            case TIMER_STARTED, TIMER_FIRED, WORKFLOW_SIGNALED, MARKER_RECORDED -> null;
            case WORKFLOW_CANCEL_REQUESTED -> {
                instance.setCancelRequested(true);
                yield null;
            }
            case WORKFLOW_CANCELED -> {
                instance.setStatus(WorkflowStatus.CANCELED);
                instance.setOutputJson(null);
                clearWorkflowTask(instance);
                yield null;
            }
            case WORKFLOW_TERMINATED -> {
                terminate(instance, databaseNow);
                yield null;
            }
            case WORKFLOW_COMPLETED -> {
                instance.setStatus(WorkflowStatus.COMPLETED);
                instance.setOutputJson(event.payloadJson());
                instance.setError(null);
                clearWorkflowTask(instance);
                yield null;
            }
            case WORKFLOW_FAILED -> {
                instance.setStatus(compensated(instance) ? WorkflowStatus.COMPENSATED : WorkflowStatus.FAILED);
                instance.setOutputJson(null);
                instance.setError(event.error());
                clearWorkflowTask(instance);
                yield null;
            }
            case CHILD_WORKFLOW_STARTED -> null;
            case CHILD_WORKFLOW_COMPLETED, CHILD_WORKFLOW_FAILED -> null;
            case WORKFLOW_CONTINUED_AS_NEW -> {
                instance.setStatus(WorkflowStatus.CONTINUED_AS_NEW);
                instance.setOutputJson(null);
                instance.setError(null);
                instance.setContinuedWorkflowId(event.relatedWorkflowId());
                clearWorkflowTask(instance);
                yield null;
            }
        };
    }

    /**
     * Dispatch delay for a workflow-task attempt: zero for attempt 1, then the
     * initial backoff doubling per attempt, capped at the maximum.
     *
     * @param attempt workflow-task attempt, 1 or higher
     * @return delay to add to the engine clock
     */
    Duration retryBackoff(int attempt) {
        if (attempt <= 1 || retryInitialBackoff.isZero()) {
            return Duration.ZERO;
        }
        Duration delay = retryInitialBackoff;
        for (int i = 2; i < attempt && delay.compareTo(retryMaxBackoff) < 0; i++) {
            delay = delay.multipliedBy(2);
        }
        return delay.compareTo(retryMaxBackoff) > 0 ? retryMaxBackoff : delay;
    }

    /**
     * Records the outstanding workflow task on the instance.
     *
     * @param instance projection row
     * @param eventId {@code WORKFLOW_TASK_SCHEDULED} id
     * @param attempt task attempt; null is treated as 1
     */
    private void scheduleWorkflowTask(WorkflowInstanceEntity instance, long eventId, Integer attempt) {
        int taskAttempt = attempt == null ? 1 : attempt;
        Instant dispatchAt = clock.instant().plus(retryBackoff(taskAttempt));
        instance.setWorkflowTaskScheduledEventId(eventId);
        instance.setWorkflowTaskAttempt(taskAttempt);
        instance.setWorkflowTaskDispatchAt(dispatchAt);
        instance.setWorkflowTaskDeadlineAt(dispatchAt.plus(workflowTaskTimeout));
    }

    /**
     * Closes the execution as {@code TERMINATED} and stops running activities
     * in the projection. Tokens and timers are dropped by the executor in the
     * same transaction. No workflow task is left outstanding.
     *
     * @param instance locked projection row
     * @param databaseNow transaction time for {@code completed_at}; may be null
     */
    private static void terminate(WorkflowInstanceEntity instance, Instant databaseNow) {
        instance.setStatus(WorkflowStatus.TERMINATED);
        instance.setOutputJson(null);
        clearWorkflowTask(instance);
        for (WorkflowStepEntity step : instance.getSteps()) {
            if (step.getStatus() == StepStatus.RUNNING) {
                step.setStatus(StepStatus.FAILED);
                step.setError("TERMINATED");
                step.setDeadlineAt(null);
                step.setHeartbeatDeadlineAt(null);
                step.setCompletedAt(databaseNow);
            }
        }
    }

    /**
     * Clears the outstanding workflow task. The attempt stays so a retry can count from it.
     *
     * @param instance projection row
     */
    private static void clearWorkflowTask(WorkflowInstanceEntity instance) {
        instance.setWorkflowTaskScheduledEventId(null);
        instance.setWorkflowTaskDispatchAt(null);
        instance.setWorkflowTaskDeadlineAt(null);
    }

    /**
     * Starts the activity's attempt in the projection, inserting a row when needed.
     *
     * @param instance projection row
     * @param event {@code ACTIVITY_SCHEDULED} draft
     * @param eventId its id
     * @param databaseNow transaction time for {@code started_at}
     * @return the {@code RUNNING} row
     */
    private WorkflowStepEntity scheduleActivity(
            WorkflowInstanceEntity instance,
            NewHistoryEvent event,
            long eventId,
            Instant databaseNow
    ) {
        String name = event.activityName();
        WorkflowStepEntity step = findStep(instance, name);
        if (step == null) {
            step = new WorkflowStepEntity();
            step.setId(UUID.randomUUID());
            step.setName(name);
            step.setPosition(nextPosition(instance));
            step.setStatus(StepStatus.PENDING);
            step.setAttempt(0);
            instance.addStep(step);
            entityManager.persist(step);
        }
        Instant now = clock.instant();
        step.setStatus(StepStatus.RUNNING);
        step.setAttempt(step.getAttempt() + 1);
        step.setScheduledEventId(eventId);
        step.setStartedAt(databaseNow);
        step.setCompletedAt(null);
        step.setOutputJson(null);
        step.setError(null);
        step.setDeadlineAt(event.timeoutMillis() == null ? null : now.plusMillis(event.timeoutMillis()));
        step.setNextAttemptAt(republishAfter.isZero() ? null : now.plus(republishAfter));

        if (isCompensation(instance, name)) {
            instance.setStatus(WorkflowStatus.COMPENSATING);
        } else if (instance.getStatus() == WorkflowStatus.PENDING) {
            instance.setStatus(WorkflowStatus.RUNNING);
        }
        instance.setCurrentStep(name);
        return step;
    }

    /**
     * Completes the activity's row and, for a compensation, marks the forward row.
     *
     * @param instance projection row
     * @param event {@code ACTIVITY_COMPLETED} draft
     * @param databaseNow transaction time for {@code completed_at}
     * @return the {@code COMPLETED} row
     */
    private WorkflowStepEntity completeActivity(
            WorkflowInstanceEntity instance,
            NewHistoryEvent event,
            Instant databaseNow
    ) {
        WorkflowStepEntity step = requireStep(instance, event.activityName());
        if (event.attempt() != null) {
            step.setAttempt(event.attempt());
        }
        step.setStatus(StepStatus.COMPLETED);
        step.setOutputJson(event.payloadJson());
        step.setError(null);
        step.setCompletedAt(databaseNow);
        step.setHeartbeatDeadlineAt(null);
        WorkflowDefinition definition = definitions.findByType(instance.getType()).orElse(null);
        if (definition != null) {
            definition.forwardOf(event.activityName())
                    .map(forward -> findStep(instance, forward))
                    .ifPresent(forward -> forward.setStatus(StepStatus.COMPENSATED));
        }
        return step;
    }

    /**
     * Fails the activity's row with the event's error.
     *
     * @param instance projection row
     * @param event {@code ACTIVITY_FAILED} or {@code ACTIVITY_TIMED_OUT} draft
     * @param databaseNow transaction time for {@code completed_at}
     * @return the {@code FAILED} row
     */
    private WorkflowStepEntity failActivity(
            WorkflowInstanceEntity instance,
            NewHistoryEvent event,
            Instant databaseNow
    ) {
        WorkflowStepEntity step = requireStep(instance, event.activityName());
        if (event.attempt() != null) {
            step.setAttempt(event.attempt());
        }
        step.setStatus(StepStatus.FAILED);
        step.setError(event.error());
        step.setHeartbeatDeadlineAt(null);
        if (event.payloadJson() != null) {
            step.setOutputJson(event.payloadJson());
        }
        step.setCompletedAt(databaseNow);
        return step;
    }

    /**
     * True when at least one compensation row exists and all of them completed.
     *
     * @param instance projection row
     * @return whether a failed close should read {@code COMPENSATED}
     */
    private boolean compensated(WorkflowInstanceEntity instance) {
        List<WorkflowStepEntity> compensations = instance.getSteps().stream()
                .filter(step -> isCompensation(instance, step.getName()))
                .toList();
        return !compensations.isEmpty()
                && compensations.stream().allMatch(step -> step.getStatus() == StepStatus.COMPLETED);
    }

    private boolean isCompensation(WorkflowInstanceEntity instance, String activityName) {
        return definitions.findByType(instance.getType())
                .map(definition -> definition.isCompensation(activityName))
                .orElse(false);
    }

    private static WorkflowStepEntity findStep(WorkflowInstanceEntity instance, String name) {
        return instance.getSteps().stream()
                .filter(step -> step.getName().equals(name))
                .findFirst()
                .orElse(null);
    }

    private static WorkflowStepEntity requireStep(WorkflowInstanceEntity instance, String name) {
        WorkflowStepEntity step = findStep(instance, name);
        if (step == null) {
            throw new IllegalStateException("no projection row for activity " + name);
        }
        return step;
    }

    private static int nextPosition(WorkflowInstanceEntity instance) {
        return instance.getSteps().stream()
                .mapToInt(WorkflowStepEntity::getPosition)
                .max()
                .orElse(-1) + 1;
    }
}
