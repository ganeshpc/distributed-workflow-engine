package com.workflowengine.history;

import com.workflowengine.api.workflow.HistoryEvent;
import com.workflowengine.api.workflow.HistoryEventType;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowStepEntity;
import com.workflowengine.shard.ShardOwnership;
import com.workflowengine.visibility.VisibilityTaskWriter;
import jakarta.persistence.EntityManager;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.UUID;

/**
 * Appends to and reads the execution history in {@code workflow_event}.
 *
 * <p>Since Phase 14 the history is the source of truth. {@link #append} is the
 * only way an event is written: it assigns the next {@code event_id} from
 * {@code workflow_instance.last_event_id}, applies the event to the projection
 * through {@link WorkflowProjection}, and persists the row, all inside the
 * caller's transaction. The instance row is therefore dirty in every append
 * transaction, which is what makes JPA {@code @Version} increase by exactly one
 * per append transaction. Rows are never updated or deleted.
 *
 * <p>{@link #read} returns the log oldest first, and {@link #toApi} turns a row
 * into the {@link HistoryEvent} a worker replays.
 *
 * <p>The same transaction enqueues one visibility task
 * ({@link VisibilityTaskWriter}) for the state after its last event. Callers
 * run {@link ShardOwnership#fence} before this type appends, and the task
 * insert is deferred to {@code beforeCommit}, so a rejected fence rolls the
 * task back with the history. That insert does not add a second
 * {@code @Version} increment. The visibility row is not the projection.
 * The task stores the execution's shard so each server indexes only shards
 * it holds.
 *
 * <p>Concurrency: callers lock the instance row and the shard lease before
 * appending, so ids are assigned by one owner at a time per execution; the
 * primary key
 * {@code (workflow_instance_id, event_id)} rejects a second writer that skipped
 * the lock. Each row records that owner's id. Spring singleton. Append fails
 * without a surrounding transaction rather than opening its own.
 */
@Component
public class WorkflowHistory {

    private final WorkflowEventRepository events;
    private final WorkflowProjection projection;
    private final EntityManager entityManager;
    private final ShardOwnership ownership;
    private final VisibilityTaskWriter visibilityTasks;

    /**
     * Builds the history writer and reader.
     *
     * @param events history table
     * @param projection applies each appended event to the projection rows
     * @param entityManager persists event rows and reads the database clock
     * @param ownership server id stamped on each new event; the caller fences
     * @param visibilityTasks enqueues the list-index task for this transaction
     */
    public WorkflowHistory(
            WorkflowEventRepository events,
            WorkflowProjection projection,
            EntityManager entityManager,
            ShardOwnership ownership,
            VisibilityTaskWriter visibilityTasks
    ) {
        this.events = events;
        this.projection = projection;
        this.entityManager = entityManager;
        this.ownership = ownership;
        this.visibilityTasks = visibilityTasks;
    }

    /**
     * Appends one event to a managed execution and applies it to the projection.
     *
     * <p>Must run inside the transaction that holds the instance row lock.
     *
     * @param instance managed, locked projection row
     * @param event draft to append; not null
     * @param databaseNow PostgreSQL {@code now()} for this transaction, from
     * {@link #databaseNow()}; may be null for events that stamp no timestamp
     * @return the persisted event row
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public WorkflowEventEntity append(WorkflowInstanceEntity instance, NewHistoryEvent event, Instant databaseNow) {
        WorkflowEventEntity row = prepare(instance, event, databaseNow);
        entityManager.persist(row);
        visibilityTasks.enqueue(instance, databaseNow);
        return row;
    }

    /**
     * Assigns an id and applies {@code event} to {@code instance} without
     * persisting the row.
     *
     * <p>Admission uses this so the new instance row is inserted once, already
     * carrying {@code last_event_id} and the first workflow task, before its
     * events are inserted with {@link #persist}.
     *
     * @param instance projection row, new or managed
     * @param event draft; not null
     * @param databaseNow transaction time, or null when the event stamps none
     * @return the unsaved event row
     */
    public WorkflowEventEntity prepare(WorkflowInstanceEntity instance, NewHistoryEvent event, Instant databaseNow) {
        long id = instance.getLastEventId() + 1;
        instance.setLastEventId(id);
        WorkflowStepEntity step = projection.apply(instance, event, id, databaseNow);

        WorkflowEventEntity row = new WorkflowEventEntity();
        row.setWorkflowInstanceId(instance.getId());
        row.setEventId(id);
        row.setEventType(event.type());
        row.setInstanceStatus(instance.getStatus());
        row.setScheduledEventId(event.scheduledEventId());
        row.setPayloadJson(event.payloadJson());
        row.setError(event.error());
        row.setDetail(event.detail());
        row.setTimeoutMs(event.timeoutMillis());
        row.setEventName(event.eventName());
        row.setFireAt(event.fireAt());
        row.setParentWorkflowId(event.parentWorkflowId());
        row.setRelatedWorkflowId(event.relatedWorkflowId());
        row.setWorkflowType(event.workflowType());
        if (step != null) {
            row.setStepName(step.getName());
            row.setStepPosition(step.getPosition());
            row.setAttempt(step.getAttempt());
            row.setStepStatus(step.getStatus());
        } else {
            row.setStepName(event.activityName());
            row.setAttempt(event.attempt());
        }
        row.setOwnerId(ownership.ownerId());
        return row;
    }

    /**
     * Persists rows built by {@link #prepare}, in order, and enqueues one
     * visibility task for {@code instance}'s state after those events.
     *
     * @param instance projection row the events were prepared against; already persisted
     * @param rows unsaved event rows; the instance row must already be persisted
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public void persist(WorkflowInstanceEntity instance, List<WorkflowEventEntity> rows) {
        rows.forEach(entityManager::persist);
        visibilityTasks.enqueue(instance, null);
    }

    /**
     * Reads PostgreSQL {@code now()} for the current transaction.
     *
     * <p>Call before changing any entity so the query does not flush a
     * half-applied change. {@code started_at} and {@code completed_at} use this
     * value, so they stay database-assigned.
     *
     * @return the transaction timestamp
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Instant databaseNow() {
        Object value = entityManager.createNativeQuery("select now()").getSingleResult();
        return switch (value) {
            case Instant instant -> instant;
            case OffsetDateTime offset -> offset.toInstant();
            case ZonedDateTime zoned -> zoned.toInstant();
            case Timestamp timestamp -> timestamp.toInstant();
            default -> throw new IllegalStateException("unexpected now() type " + value.getClass().getName());
        };
    }

    /**
     * Reads the execution's history, oldest event first.
     *
     * @param workflowId execution id
     * @return empty when nothing has been appended
     */
    @Transactional(readOnly = true)
    public List<WorkflowEventEntity> read(UUID workflowId) {
        return events.findByWorkflowInstanceIdOrderByEventIdAsc(workflowId);
    }

    /**
     * Reads the execution's history as replay events, oldest first.
     *
     * @param workflowId execution id
     * @return empty when nothing has been appended
     */
    @Transactional(readOnly = true)
    public List<HistoryEvent> readApi(UUID workflowId) {
        return read(workflowId).stream().map(WorkflowHistory::toApi).toList();
    }

    /**
     * Copies the replayable fields of one row into the worker-facing record.
     * Projection statuses, {@code detail}, and the appending server's
     * {@code owner_id} are not copied. A marker's change id is copied from
     * {@code step_name} and its version from {@code attempt}.
     *
     * @param row stored event
     * @return replay event
     */
    public static HistoryEvent toApi(WorkflowEventEntity row) {
        boolean activity = row.getEventType() == HistoryEventType.ACTIVITY_SCHEDULED
                || row.getEventType() == HistoryEventType.ACTIVITY_COMPLETED
                || row.getEventType() == HistoryEventType.ACTIVITY_FAILED
                || row.getEventType() == HistoryEventType.ACTIVITY_TIMED_OUT;
        boolean marker = row.getEventType() == HistoryEventType.MARKER_RECORDED;
        return new HistoryEvent(
                row.getEventId(),
                row.getEventType(),
                activity || marker ? row.getStepName() : null,
                row.getScheduledEventId(),
                row.getAttempt(),
                row.getPayloadJson(),
                row.getError(),
                row.getTimeoutMs(),
                row.getEventName(),
                row.getFireAt() == null ? null : row.getFireAt().toEpochMilli(),
                row.getParentWorkflowId(),
                row.getRelatedWorkflowId(),
                row.getWorkflowType()
        );
    }
}
