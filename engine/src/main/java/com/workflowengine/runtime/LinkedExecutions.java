package com.workflowengine.runtime;

import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.api.workflow.StartChildWorkflowAttributes;
import com.workflowengine.api.workflow.WorkflowCommand;
import com.workflowengine.domain.WorkflowDefinition;
import com.workflowengine.domain.WorkflowDefinitionRegistry;
import com.workflowengine.history.NewHistoryEvent;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.timer.WorkflowTimerRepository;
import jakarta.persistence.EntityManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Admits a child run or a continue-as-new run inside the caller's transaction,
 * and notifies a parent when a child run actually closes.
 *
 * <p>Phase 19. Both the parent's (or the closing run's) history event and the
 * new {@code workflow_instance} row are written here, then committed by the
 * caller. They share one Postgres database, so this is one local transaction,
 * not XA and not an outbox. A crash before commit leaves neither the event nor
 * the new run. A crash after commit leaves both. The new run's idempotency key
 * is derived from the command ({@code child:<parent>:<task event>:<index>} or
 * {@code can:<closed run>}), so a replay that tried to insert again would
 * collide instead of creating a second run. The command matcher already
 * refuses to extend history with a command that was committed, which is the
 * path that normally prevents the second insert.
 *
 * <p>The new run stores the caller's {@code shard_id} and does not recompute
 * it from the new id. Parent and child, and a run and its continuation, then
 * share one shard, so the caller's fence covers the parent event, the new
 * run, both visibility tasks, and a later child-close notification. A
 * transfer-task outbox would place the new run on the shard of its own id,
 * but this transaction can fence only one lease and would give up the
 * single-commit crash rule. Phase 22 adds replicas of an owner. A hot parent
 * pins its children and continued runs to its shard.
 *
 * <p>The caller locks the runs. When a child close also updates its parent,
 * the caller locks the smaller id first so that lock cannot deadlock with a
 * decision on the parent. This type does not publish tasks; the caller does
 * that after commit. It does not flush: a flush would also write the already
 * dirty parent and bump {@code @Version} a second time in the same transaction.
 * {@link WorkflowHistory#persist} enqueues the new run for the visibility index;
 * that insert waits until {@code beforeCommit} and does not add a version bump.
 * The child row is {@code persist}ed before its events so the insert order
 * satisfies the history foreign key. The new run copies the type's workflow
 * task queue onto {@code task_queue}. Its task token is not inserted here:
 * {@code TaskAttempts.mintWorkflow} flushes the persistence context, and a
 * flush in this transaction would also write the already-dirty parent and
 * bump {@code @Version} a second time. The first publish of the new run mints
 * the token. Stickiness is keyed by run id, and this method does not copy
 * {@code workflow_sticky}, so a new run starts with an empty history on the
 * normal queue.
 *
 * <p>Continue-as-new drops unfired {@code workflow_timer} rows for the closing
 * run and does not copy them, or any signal, onto the new run. The new run's
 * history starts at {@code WORKFLOW_ADMITTED}. A signal sent to the closed run
 * id is rejected. A timer that fires after the close finds the run closed, or
 * finds no row, and appends nothing.
 *
 * <p>Parent close policy is abandon. A running child is left running when its
 * parent closes, including when Phase 23 cancels or terminates the parent.
 * The child sees no cancel request and no terminate event. Terminate of the
 * parent is one fenced transaction on the shared shard: this type is not
 * called, and the child row is not locked. A later child result is not
 * appended to a terminal parent, including a parent that has
 * {@code CONTINUED_AS_NEW}, {@code CANCELED}, or {@code TERMINATED}. The child
 * notifies the run that started it. A later run of that parent does not
 * inherit the in-flight child. That limit stays until continue-as-new of a
 * parent must keep waiting on children it already started.
 *
 * <p>Spring singleton. The mutating methods require the caller's transaction.
 * A bad child command is rejected with a reason string and is not admitted.
 */
@Component
@Slf4j
public class LinkedExecutions {

    private final WorkflowHistory history;
    private final WorkflowDefinitionRegistry definitions;
    private final WorkflowInstanceRepository instances;
    private final EntityManager entityManager;
    private final ObjectMapper json;
    private final WorkflowTimerRepository timers;

    /**
     * Wires the linked-run writer.
     *
     * @param history appends events and prepares the new run's first events
     * @param definitions registry used to reject an unknown child type
     * @param instances existence check for an explicit child id
     * @param entityManager persists the new run without flushing the caller
     * @param json validates input text before it is stored as JSONB
     * @param timers unfired timers dropped when a run continues as new
     */
    public LinkedExecutions(
            WorkflowHistory history,
            WorkflowDefinitionRegistry definitions,
            WorkflowInstanceRepository instances,
            EntityManager entityManager,
            ObjectMapper json,
            WorkflowTimerRepository timers
    ) {
        this.history = history;
        this.definitions = definitions;
        this.instances = instances;
        this.entityManager = entityManager;
        this.json = json;
        this.timers = timers;
    }

    /**
     * Why {@code command} must not be appended, or null when it may.
     *
     * <p>Called before any event of the workflow-task transaction is appended.
     * Structural mistakes (a command after close, a repeated child id) are
     * {@link CommandMatcher}'s job. This method checks facts the matcher does
     * not have: the type is registered, the id is a UUID that is not already a
     * run, and the input is JSON.
     *
     * @param command one new command; not null
     * @return a {@code BAD_COMMAND} detail, or null
     */
    public String rejectReason(WorkflowCommand command) {
        return switch (command.type()) {
            case START_CHILD_WORKFLOW -> rejectChild(command.startChild());
            case CONTINUE_AS_NEW -> jsonText(command.continueAsNew().inputJson());
            default -> null;
        };
    }

    /**
     * Appends {@code CHILD_WORKFLOW_STARTED} on {@code parent} and admits the child.
     *
     * <p>Must run inside the transaction that already holds {@code parent}'s row
     * lock, after that transaction's {@code WORKFLOW_TASK_COMPLETED}. Does not
     * submit the dispatcher.
     *
     * @param parent locked parent run
     * @param attributes child type, input, and optional id
     * @param scheduledEventId workflow task whose command this is
     * @param index position of the command among the task's new commands
     * @param databaseNow transaction time; child admission stamps no step clock
     * @return the child run id
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID startChild(
            WorkflowInstanceEntity parent,
            StartChildWorkflowAttributes attributes,
            long scheduledEventId,
            int index,
            Instant databaseNow
    ) {
        UUID childId = attributes.workflowId() == null
                ? UUID.randomUUID()
                : UUID.fromString(attributes.workflowId());
        history.append(parent, NewHistoryEvent.childStarted(
                attributes.workflowType(), childId, attributes.inputJson()), databaseNow);
        WorkflowDefinition definition = definitions.findByType(attributes.workflowType()).orElseThrow();
        String key = "child:" + parent.getId() + ":" + scheduledEventId + ":" + index;
        admit(childId, childId, definition.type(), definition.version(), attributes.inputJson(), key,
                definition.workflowTaskQueue(), parent.getId(), null, databaseNow, parent.getShardId());
        log.info("child workflow started workflowId={} type={} step=null attempt={} status={} version={} "
                        + "childWorkflowId={} childType={}",
                parent.getId(), parent.getType(), parent.getWorkflowTaskAttempt(), parent.getStatus(),
                parent.getVersion() + 1, childId, attributes.workflowType());
        return childId;
    }

    /**
     * Appends {@code WORKFLOW_CONTINUED_AS_NEW} on {@code from} and admits the next run.
     *
     * <p>The next run copies the lineage and the parent. Its history is only
     * admission and the first workflow task. Pending timers on {@code from}
     * are deleted here and are not started on the next run. Signals already
     * recorded on {@code from} stay there. Must run inside the transaction
     * that holds {@code from}'s lock. Does not submit the dispatcher.
     *
     * @param from locked run that is continuing
     * @param inputJson input of the next run; valid JSON
     * @param databaseNow transaction time
     * @return the new run id
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID continueAsNew(WorkflowInstanceEntity from, String inputJson, Instant databaseNow) {
        UUID nextId = UUID.randomUUID();
        history.append(from, NewHistoryEvent.continuedAsNew(nextId, inputJson), databaseNow);
        timers.deleteAll(timers.findByWorkflowInstanceId(from.getId()));
        admit(nextId, from.getLineageId(), from.getType(), from.getDefinitionVersion(), inputJson,
                "can:" + from.getId(), from.getTaskQueue(), from.getParentWorkflowId(), from.getId(), databaseNow,
                from.getShardId());
        log.info("workflow continued workflowId={} type={} step={} status={} version={} nextWorkflowId={}",
                from.getId(), from.getType(), from.getCurrentStep(), from.getStatus(),
                from.getVersion() + 1, nextId);
        return nextId;
    }

    /**
     * Appends the child's result to {@code parent} when the child run has closed
     * for real and the parent is still open, and schedules a workflow task when
     * the parent does not already have one.
     *
     * <p>Continue-as-new is not a result: the next run of the child still carries
     * {@code parent}. {@code COMPLETED} becomes {@code CHILD_WORKFLOW_COMPLETED}.
     * {@code FAILED} and {@code COMPENSATED} become {@code CHILD_WORKFLOW_FAILED}.
     * The related id is the child's lineage, which is the id the parent stored
     * at start. A terminal parent is left unchanged (abandon).
     *
     * @param child locked child run whose close event is already appended
     * @param parent locked parent, or null when {@code child} is not a child
     * @param databaseNow transaction time
     * @return the parent id when a workflow task was scheduled for it; otherwise null
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID notifyParent(WorkflowInstanceEntity child, WorkflowInstanceEntity parent, Instant databaseNow) {
        if (parent == null || !open(parent)) {
            return null;
        }
        if (parent.getShardId() != child.getShardId()) {
            throw new IllegalStateException("child " + child.getId() + " is not on the parent shard");
        }
        WorkflowStatus status = child.getStatus();
        boolean succeeded = status == WorkflowStatus.COMPLETED;
        boolean failed = status == WorkflowStatus.FAILED || status == WorkflowStatus.COMPENSATED;
        if (!succeeded && !failed) {
            return null;
        }
        UUID link = child.getLineageId();
        if (succeeded) {
            history.append(parent, NewHistoryEvent.childCompleted(link, child.getOutputJson()), databaseNow);
        } else {
            String error = child.getError();
            history.append(parent, NewHistoryEvent.childFailed(link,
                    error == null || error.isBlank() ? "CHILD_WORKFLOW_FAILED" : error), databaseNow);
        }
        log.info("child workflow closed workflowId={} type={} step=null attempt={} status={} version={} "
                        + "parentWorkflowId={} childStatus={}",
                child.getId(), child.getType(), child.getWorkflowTaskAttempt(), child.getStatus(),
                child.getVersion() + 1, parent.getId(), status);
        if (parent.getWorkflowTaskScheduledEventId() != null) {
            return null;
        }
        history.append(parent, NewHistoryEvent.workflowTaskScheduled(1), databaseNow);
        return parent.getId();
    }

    /**
     * Inserts one linked run at version 0 with its first two events.
     *
     * <p>Does not flush. {@code lineageId} is not an event field; it is assigned
     * here. The parent and the previous run are carried on {@code WORKFLOW_ADMITTED}
     * so the projection copies them. {@code taskQueue} is the normal Phase 15
     * queue. {@code shardId} is the caller's shard, not the hash of {@code id}.
     * No sticky row is written: the new run id has an empty history and
     * must not be routed with another run's cached prefix.
     */
    private void admit(
            UUID id,
            UUID lineageId,
            String type,
            int definitionVersion,
            String inputJson,
            String idempotencyKey,
            String taskQueue,
            UUID parentWorkflowId,
            UUID continuedFrom,
            Instant databaseNow,
            int shardId
    ) {
        if (idempotencyKey.length() > 128) {
            throw new IllegalStateException("linked idempotency key exceeds 128 characters");
        }
        if (taskQueue == null || taskQueue.isBlank()) {
            throw new IllegalStateException("linked run has no workflow task queue");
        }
        WorkflowInstanceEntity run = new WorkflowInstanceEntity();
        run.setId(id);
        run.setLineageId(lineageId);
        run.setShardId(shardId);
        run.setType(type);
        run.setDefinitionVersion(definitionVersion);
        run.setStatus(WorkflowStatus.PENDING);
        run.setInputJson(inputJson);
        run.setIdempotencyKey(idempotencyKey);
        run.setTaskQueue(taskQueue);
        List<WorkflowEventEntity> events = List.of(
                history.prepare(run, NewHistoryEvent.admitted(inputJson, parentWorkflowId, continuedFrom), databaseNow),
                history.prepare(run, NewHistoryEvent.workflowTaskScheduled(1), databaseNow));
        entityManager.persist(run);
        history.persist(run, events);
    }

    private String rejectChild(StartChildWorkflowAttributes attributes) {
        if (attributes.workflowType().length() > 64) {
            return "child workflow type is too long";
        }
        if (definitions.findByType(attributes.workflowType()).isEmpty()) {
            return "unknown child workflow type " + attributes.workflowType();
        }
        String jsonError = jsonText(attributes.inputJson());
        if (jsonError != null) {
            return jsonError;
        }
        if (attributes.workflowId() == null) {
            return null;
        }
        UUID childId;
        try {
            childId = UUID.fromString(attributes.workflowId());
        } catch (IllegalArgumentException ex) {
            return "child workflow id is not a UUID";
        }
        if (instances.existsById(childId)) {
            return "child workflow id already exists";
        }
        return null;
    }

    private String jsonText(String jsonText) {
        try {
            json.readTree(jsonText);
            return null;
        } catch (JacksonException ex) {
            return "input is not JSON";
        }
    }

    /**
     * Whether a run can still receive a child result. {@code CONTINUED_AS_NEW}
     * is terminal, which is the abandon rule for a parent that already continued.
     *
     * @param instance projection row
     * @return true for {@code PENDING}, {@code RUNNING}, and {@code COMPENSATING}
     */
    private static boolean open(WorkflowInstanceEntity instance) {
        WorkflowStatus status = instance.getStatus();
        return status == WorkflowStatus.PENDING
                || status == WorkflowStatus.RUNNING
                || status == WorkflowStatus.COMPENSATING;
    }
}
