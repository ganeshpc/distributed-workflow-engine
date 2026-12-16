package com.workflowengine.application;

import com.workflowengine.api.StartWorkflowCommand;
import com.workflowengine.api.StepStatus;
import com.workflowengine.api.WorkflowStatus;
import com.workflowengine.domain.StepDefinition;
import com.workflowengine.history.NewHistoryEvent;
import com.workflowengine.history.WorkflowEventEntity;
import com.workflowengine.history.WorkflowHistory;
import com.workflowengine.domain.WorkflowDefinition;
import com.workflowengine.domain.WorkflowDefinitionRegistry;
import com.workflowengine.matching.TaskAttempts;
import com.workflowengine.persistence.WorkflowInstanceEntity;
import com.workflowengine.persistence.WorkflowInstanceRepository;
import com.workflowengine.persistence.WorkflowStepEntity;
import com.workflowengine.runtime.WorkflowDispatcher;
import com.workflowengine.shard.ShardNotOwnedException;
import com.workflowengine.shard.ShardOwnership;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.UUID;

/**
 * Admits a new execution and, after commit, hands its first workflow task to
 * the dispatcher.
 *
 * <p>This is the admission service: it is the only writer that creates
 * executions. It submits via {@link WorkflowDispatcher} only for the INSERT
 * winner. HTTP adapters in {@code com.workflowengine.web} call this type; they
 * do not talk to the executor or repositories directly.
 *
 * <p><strong>Admit-then-run</strong> and <strong>idempotent admission</strong>:
 * the admit transaction inserts the instance as {@code PENDING}, {@code version = 0},
 * {@code current_step} null, and one {@code PENDING} step per forward activity of
 * the definition, and appends the first two history events:
 * {@code WORKFLOW_ADMITTED} (with the input) and {@code WORKFLOW_TASK_SCHEDULED}
 * (attempt 1), and a task token for that first workflow task. The instance row
 * is inserted once, already carrying that outstanding workflow task and its
 * task queue, so {@code version} stays 0. The returned snapshot is
 * that admit aggregate. Callers must not reload it after submit. The worker's
 * decision code, not this class, decides what runs first.
 * Concurrent posts with the same key serialize on
 * {@code uq_workflow_instance_idempotency_key}. Only the INSERT winner
 * submits the executor. The unique-violation path returns the existing
 * snapshot and does not submit.
 *
 * <p>Concurrency: many request threads may call {@link #start} at once. This
 * type is a Spring singleton; it holds no per-request state.
 *
 * <p>Failure handling: validation throws {@link InvalidStartWorkflowException}
 * (HTTP 400). Unique-key conflict reloads the existing row and returns
 * {@code created = false}. Executor-thread failures after a successful admit
 * are not reported on this call; clients poll GET.
 *
 * <p>Phase 21: the new id is chosen so its shard is one this process holds.
 * The admit transaction fences that shard before inserting, and stamps
 * {@code shard_id}. An idempotent retry of an existing key appends nothing
 * and does not need to own the shard. When this process holds no shard,
 * {@link ShardNotOwnedException} leaves the request thread for HTTP 503.
 */
@Slf4j
@Service
public class StartWorkflowService {

    private final WorkflowInstanceRepository instances;
    private final WorkflowDefinitionRegistry definitions;
    private final WorkflowDispatcher dispatcher;
    private final WorkflowHistory history;
    private final ShardOwnership ownership;
    private final TaskAttempts taskAttempts;
    private final TransactionTemplate transactionTemplate;

    /**
     * Wires admission. The transaction template is built here so the admit transaction is
     * explicit and not a class-level {@code @Transactional} around invoke.
     *
     * @param instances instance repository
     * @param definitions type registry
     * @param dispatcher submit-once runner after the admit transaction
     * @param history prepares {@code WORKFLOW_ADMITTED} and the first {@code WORKFLOW_TASK_SCHEDULED}
     * @param ownership chooses an id on a held shard and fences the admit transaction
     * @param taskAttempts mints the token for that first workflow task in the admit transaction
     * @param transactionManager used only for admit insert
     */
    public StartWorkflowService(
            WorkflowInstanceRepository instances,
            WorkflowDefinitionRegistry definitions,
            WorkflowDispatcher dispatcher,
            WorkflowHistory history,
            ShardOwnership ownership,
            TaskAttempts taskAttempts,
            PlatformTransactionManager transactionManager
    ) {
        this.instances = instances;
        this.definitions = definitions;
        this.dispatcher = dispatcher;
        this.history = history;
        this.ownership = ownership;
        this.taskAttempts = taskAttempts;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    /**
     * Admits a workflow on the HTTP request thread.
     *
     * @param command validated type, key, and input JSON; must not be null
     * @return admit snapshot when {@code created} is true; current snapshot otherwise
     * @throws InvalidStartWorkflowException when type, key, or input is invalid
     * @throws ShardNotOwnedException when this process holds no shard and the key is new, or loses the lease during admit
     * @apiNote {@code 201} is not terminal. Poll GET. An existing key is returned even when this process holds no shard.
     */
    public AdmissionResult start(StartWorkflowCommand command) {
        WorkflowDefinition definition = validate(command);
        UUID workflowId;
        try {
            workflowId = ownership.workflowIdOnHeldShard();
        } catch (ShardNotOwnedException ex) {
            return instances.findByIdempotencyKey(command.idempotencyKey())
                    .map(existing -> {
                        log.info("workflow admitted existing workflowId={} type={} status={} version={}",
                                existing.getId(), existing.getType(), existing.getStatus(), existing.getVersion());
                        return new AdmissionResult(false, WorkflowSnapshots.from(existing));
                    })
                    .orElseThrow(() -> ex);
        }

        WorkflowInstanceEntity created;
        try {
            created = transactionTemplate.execute(status -> insert(workflowId, command, definition));
        } catch (DataIntegrityViolationException ex) {
            if (!isIdempotencyKeyViolation(ex)) {
                throw ex;
            }
            WorkflowInstanceEntity existing = instances.findByIdempotencyKey(command.idempotencyKey())
                    .orElseThrow(() -> new IllegalStateException(
                            "idempotency key not found after unique violation"));
            log.info("workflow admitted existing workflowId={} type={} status={} version={}",
                    existing.getId(), existing.getType(), existing.getStatus(), existing.getVersion());
            return new AdmissionResult(false, WorkflowSnapshots.from(existing));
        }

        dispatcher.submit(workflowId);
        log.info("workflow admitted workflowId={} type={} shard={} status=PENDING version=0",
                workflowId, created.getType(), created.getShardId());
        return new AdmissionResult(true, WorkflowSnapshots.from(created));
    }

    /**
     * Rejects unknown type, missing/blank/too-long key, and blank input.
     *
     * @param command admit command
     * @return registered definition
     * @throws InvalidStartWorkflowException on any validation miss
     */
    private WorkflowDefinition validate(StartWorkflowCommand command) {
        if (command == null) {
            throw new InvalidStartWorkflowException("command is required");
        }
        if (command.type() == null || command.type().isBlank()) {
            throw new InvalidStartWorkflowException("type is required");
        }
        WorkflowDefinition definition = definitions.findByType(command.type())
                .orElseThrow(() -> new InvalidStartWorkflowException("unknown workflow type"));
        String key = command.idempotencyKey();
        if (key == null || key.isBlank() || key.length() > 128) {
            throw new InvalidStartWorkflowException("idempotencyKey is required (1..128 chars)");
        }
        if (command.inputJson() == null || command.inputJson().isBlank()) {
            throw new InvalidStartWorkflowException("inputJson is required");
        }
        return definition;
    }

    /**
     * Admit transaction: insert instance {@code PENDING} plus one {@code PENDING} step per
     * forward activity, then the {@code WORKFLOW_ADMITTED} and first
     * {@code WORKFLOW_TASK_SCHEDULED} events. The events are applied to the new
     * row before it is inserted, so the row is written once at version 0. The same
     * transaction enqueues one visibility task after the fence. Flushes so unique-key races surface here.
     *
     * @param workflowId id whose shard this process holds; not null
     * @param command admit command
     * @param definition registration whose version and forward activities are copied
     * @return persisted aggregate still at version 0
     * @throws ShardNotOwnedException when the lease was lost before insert
     */
    private WorkflowInstanceEntity insert(
            UUID workflowId,
            StartWorkflowCommand command,
            WorkflowDefinition definition
    ) {
        int shard = ownership.shardOf(workflowId);
        ownership.fence(shard);
        WorkflowInstanceEntity instance = new WorkflowInstanceEntity();
        instance.setId(workflowId);
        instance.setLineageId(workflowId);
        instance.setShardId(shard);
        instance.setType(definition.type());
        instance.setDefinitionVersion(definition.version());
        instance.setStatus(WorkflowStatus.PENDING);
        instance.setInputJson(command.inputJson());
        instance.setIdempotencyKey(command.idempotencyKey());
        instance.setTaskQueue(definition.workflowTaskQueue());

        List<StepDefinition> steps = definition.steps();
        for (int i = 0; i < steps.size(); i++) {
            WorkflowStepEntity step = new WorkflowStepEntity();
            step.setId(UUID.randomUUID());
            step.setName(steps.get(i).name());
            step.setPosition(i);
            step.setStatus(StepStatus.PENDING);
            step.setAttempt(0);
            instance.addStep(step);
        }
        List<WorkflowEventEntity> events = List.of(
                history.prepare(instance, NewHistoryEvent.admitted(command.inputJson()), null),
                history.prepare(instance, NewHistoryEvent.workflowTaskScheduled(1), null));
        WorkflowInstanceEntity saved = instances.saveAndFlush(instance);
        history.persist(saved, events);
        taskAttempts.mintWorkflow(saved);
        return saved;
    }

    /**
     * Distinguishes the idempotency unique index from other integrity errors.
     *
     * @param ex Spring data-integrity wrapper
     * @return true only for {@code uq_workflow_instance_idempotency_key}
     */
    private static boolean isIdempotencyKeyViolation(DataIntegrityViolationException ex) {
        Throwable cause = ex.getMostSpecificCause();
        String message = cause.getMessage();
        return message != null && message.contains("uq_workflow_instance_idempotency_key");
    }
}
