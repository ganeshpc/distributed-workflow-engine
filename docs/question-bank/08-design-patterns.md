# 8. Design patterns

This chapter is about patterns that are actually in the code, and about a few patterns the repository refuses on purpose. Each answer names the class, table, or transaction boundary that carries the pattern. Deeper failure stories live in [failure and recovery](../final-architecture/07-failure-and-recovery.md) and [decisions](../final-architecture/08-decisions.md).

## Event sourcing and the read models

### 8.1 Where is the event log, and who is allowed to append to it?

*Difficulty: easy* · *Type: concept*

**Answer.** History lives in `workflow_event`. `WorkflowHistory.append` is the write path: it assigns the next `event_id` from `workflow_instance.last_event_id`, asks `WorkflowProjection.apply` to update the projection, and persists the row in the caller's transaction. `prepare` plus `persist` is the same writer, used when admission inserts the instance once and then stores the first events. Callers fence the shard and lock the instance before that append. Rows are not updated or deleted by this Java path.

### 8.2 The projection changes in the same transaction as the event. What does that buy, and what does it cost?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `WorkflowHistory.append` is `Propagation.MANDATORY`. It calls `prepare`, which calls `WorkflowProjection.apply`, and then `entityManager.persist` on the event row. `apply` has no transaction annotation of its own. A rollback of the caller's transaction undoes the event and the projection together. `GET /api/v1/workflows/{id}` can then be a point read of `workflow_instance` and `workflow_step` and still match history for that commit. The cost is that the projection is not an independent read model: a bug in `apply` corrupts the snapshot inside the same commit that wrote the source of truth. Nothing that decides is allowed to read those rows; workers replay `HistoryEvent`s from `WorkflowHistory.toApi`.

### 8.3 If history is append-only, why can the runtime role still change `workflow_event`?

*Difficulty: hard* · *Type: internals*

**Answer.** Append-only is a Java rule on `WorkflowHistory`, which never updates or deletes those rows. `engine/src/main/resources/db/engine-privileges.sql` grants `workflow_runtime` `SELECT`, `INSERT`, `UPDATE`, and `DELETE` on every table `workflow_migrator` creates, through `ALTER DEFAULT PRIVILEGES`. `workflow_event` is one of those tables. `V14__runtime_role_flyway_history.sql` revokes that role only on `flyway_schema_history`. A leaked runtime password can rewrite history; it cannot `CREATE` or `DROP`.

**Follow-up.** Why accept that grant? An allowlist would have to be edited for every new table (`task_attempt`, `workflow_timer`, `visibility_task`, `shard_lease`, `activity_retry`). Default privileges survive a new migration. The fence and the Java writer are the controls that are actually tested.

### 8.4 Is the visibility list CQRS?

*Difficulty: medium* · *Type: concept*

**Answer.** The point read is not an eventually consistent model: the projection is updated in the append transaction. The list is the separate read model. Each append, after the shard fence, asks `VisibilityTaskWriter.enqueue` to keep one pending snapshot per workflow id. `beforeCommit` inserts `visibility_task` rows, and `VisibilityIndexer` later upserts `workflow_visibility` on the `visibility-` thread, only for shards this process holds. `GET /api/v1/workflows` reads that index and can lag history. `GET /api/v1/workflows/{id}` stays on the projection.

### 8.5 What stops the visibility insert from bumping `@Version` a second time?

*Difficulty: hard* · *Type: internals*

**Answer.** `WorkflowInstanceEntity.version` is the only incrementer, and it rises because the append dirties `last_event_id`. `VisibilityTaskWriter` stores the pending snapshot in a transaction resource and inserts it from `TransactionSynchronization.beforeCommit` with a client-generated id. Replacing an earlier pending row for the same workflow id means one task reflects the last event in that transaction. The insert is documented to share the flush that already accounts for the instance, so happy-path `@Version` stays 11, a `CREATE_ORDER` failure stays 3, and a `PROCESS_PAYMENT` compensation stays 11.

**Follow-up.** A child admit in the same transaction is a second workflow id, so `beforeCommit` can insert that run's task too. Both tasks carry the parent's stored `shard_id`.

## Saga and commands

### 8.6 Where is the ORDER saga, and why is there no saga framework?

*Difficulty: easy* · *Type: concept*

**Answer.** Compensation is ordinary workflow code in `OrderWorkflowImpl.execute`. The function calls five activity stubs and records a name only after that call returns. On `ActivityFailure` it runs `compensate` from newest to oldest over that list. A failure inside `sendNotification` therefore compensates `CREATE_SHIPMENT` first. `COMPENSATE_SEND_NOTIFICATION` is wired on `OrderWorkflowDefinition` and is scheduled only when notification has already been added and a later step fails. The current function returns immediately after that add. `OrderWorkflowDefinition` only lays out the five forward steps and their compensation names for the projection. The engine does not interpret a saga DSL. `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are not retried.

### 8.7 What does the caller see when `PROCESS_PAYMENT` fails?

*Difficulty: medium* · *Type: scenario*

**Answer.** The worker stub fails only when `spring.profiles.active` includes `test` and the input's `failAt` names that activity (`FailAtSwitch`, `FailAt`). `OrderWorkflowImpl` catches `ActivityFailure`, compensates `RESERVE_INVENTORY` and then `CREATE_ORDER`, and throws `WorkflowFailure`. The engine records the compensation activities and closes the instance `COMPENSATED` at `@Version` 11. `failAt=CREATE_ORDER` has an empty compensation list and ends `FAILED` at version 3. An unknown `failAt` completes the saga.

**Follow-up.** A compensation activity that fails throws `WorkflowFailure` with that compensation's error and does not run the older compensations. The original forward failure is no longer the closing error.

### 8.8 How does cancel reuse that compensation list?

*Difficulty: medium* · *Type: implementation*

**Answer.** `POST /api/v1/workflows/{id}/cancel` appends `WORKFLOW_CANCEL_REQUESTED` when this process holds the shard. On replay, the SDK throws `CanceledFailure` at the next activity, sleep, await, or child wait. `OrderWorkflowImpl` catches it, runs `compensate` inside `Workflow.runDetached`, and rethrows so the run closes `CANCELED`. Activities already recorded still return their results. A parent parked on a running child closes and abandons the child: the child history gains no cancel event.

### 8.9 What is the command pattern in this engine?

*Difficulty: easy* · *Type: implementation*

**Answer.** The worker returns `WorkflowCommand` values from the start of the run. `CommandMatcher.match` is a pure function: it walks recorded command events and returns `Accepted` with only the extension, or `Rejected`. Command events are `ACTIVITY_SCHEDULED`, `TIMER_STARTED`, `MARKER_RECORDED`, `CHILD_WORKFLOW_STARTED`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `WORKFLOW_CANCELED`, and `WORKFLOW_CONTINUED_AS_NEW`. A rejection appends nothing for the commands.

### 8.10 What does command `i` have to match, and what is ignored on purpose?

*Difficulty: hard* · *Type: internals*

**Answer.** `CommandMatcher.matches` requires the same command type. An activity must repeat `activityName`. A timer must repeat timer id (`event_name`) and `timeout_ms`; `fire_at` is the engine clock and is not compared. A marker must repeat the change id and the version. A child must repeat type and id. Input JSON is not compared, because JSONB may rewrite whitespace. Heartbeat timeout and retry policy are not compared. A marker, a timer start, and a child start do not set the matcher's `closed` flag, so later commands in that completion can still extend history.

**Follow-up.** The marker's change id is stored in `workflow_event.step_name` and the version in `attempt`. `WorkflowHistory.toApi` copies `step_name` into `HistoryEvent`'s activity-name field for `MARKER_RECORDED`, and `CommandMatcher` compares `recordMarker().changeId()` to that field and `recordMarker().version()` to `attempt`.

### 8.11 `NON_DETERMINISTIC` and `BAD_COMMAND` both reject the task. What is the difference?

*Difficulty: medium* · *Type: concept*

**Answer.** Both are constants on `CommandMatcher`, and both produce `Rejected`. `NON_DETERMINISTIC` means a command disagrees with the recorded command event at that position, or replay produced fewer commands than history already has. `BAD_COMMAND` means the extension itself is illegal: a command after a closing command, a null command, a second schedule of the same activity name, a second start of the same timer id, or a second start of the same explicit child id. The engine then appends `WORKFLOW_TASK_FAILED` and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, and the execution stays open.

### 8.12 Where do `UNSUPPORTED_VERSION` and `WORKER_FAILURE` come from, if `CommandMatcher` does not define them?

*Difficulty: hard* · *Type: internals*

**Answer.** They are constants on `WorkflowExecutor`. The worker puts a failure string on the completion. `onWorkflowTaskCompleted` treats a message that starts with `UNSUPPORTED_VERSION` as that cause and anything else unexpected as `WORKER_FAILURE`. The SDK throws `UnsupportedWorkflowVersion` when `Workflow.getVersion` sees a recorded version, or `DEFAULT_VERSION` (`-1`), outside `[minSupported, maxSupported]`. The detail text is `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`. Neither cause appends the commands or closes the execution.

**Follow-up.** `OrderWorkflowDecider.decide` throws `IllegalArgumentException` when `definitionVersion` is not 1. `WorkflowTaskListener.decide` publishes that as a failure string starting with `DECIDER_EXCEPTION:`, unless the message already starts with `UNSUPPORTED_VERSION`. `WorkflowExecutor` stores the cause `WORKER_FAILURE` and leaves the execution open. A missing decider is `UNKNOWN_WORKFLOW_TYPE:<type>` and takes the same engine path.

## State, registry, and strategy

### 8.13 Why is the state machine the tables, rather than Spring Statemachine?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Instance and step status live in PostgreSQL (`WorkflowStatus`, `StepStatus`) and move only inside an append transaction that also writes history. `AGENTS.md` forbids Spring Statemachine, and the POMs do not depend on it. An in-memory state machine would forget its place on process death. `RecoveryScanner` and the pollers rebuild work from history and the matching rows. There is still no instance status `TIMED_OUT`. A start-to-close timeout on the last attempt is the event `ACTIVITY_TIMED_OUT` with error `TIMED_OUT`. Spelling of the cancel status is `CANCELED`.

### 8.14 Adding a workflow type touches a registry. What fails if two beans share a type?

*Difficulty: easy* · *Type: implementation*

**Answer.** `WorkflowDefinitionRegistry` takes every `WorkflowDefinition` bean, indexes `type()`, and throws `IllegalStateException` on a duplicate. The map is immutable after construction. A miss is an empty `Optional`, and admission turns that into HTTP 400. `ORDER` is `OrderWorkflowDefinition`: version 1, queues `order-workflows` and `order-activities` (`TaskQueueNames`), five `StepDefinition` pairs. The definition is the projection layout. It is not the decider.

**Follow-up.** The worker has the same shape. `WorkflowTaskListener` indexes `List<WorkflowDecider>` by `workflowType()` and throws if two deciders share a type. `OrderWorkflowDecider.TYPE` is `ORDER`.

### 8.15 Is `OrderWorkflowDecider` the saga?

*Difficulty: easy* · *Type: concept*

**Answer.** It is an adapter. `decide` checks definition version 1, calls `WorkflowRuntime.decide(OrderChange.implementation(), task)`, and returns the commands. Production selects `OrderWorkflowImpl`. `OrderChange` can select `VersionedOrderWorkflow` in a test. The listener has already expanded a sticky partial history; this class does not read `StickyHistoryCache`. A non-null `decision.failure()` is rethrown so the task fails and the execution stays open.

### 8.16 What must a decider guarantee?

*Difficulty: easy* · *Type: concept*

**Answer.** `WorkflowDecider.decide` replays from the first event and returns every command up to the first wait that history cannot satisfy yet. The same history must produce the same commands. Implementations are singletons with no mutable decision state, and they must not do I/O, read a clock, or draw random values. The function runs on a `workflow-sdk-` thread. The pool size is `WorkflowRuntime.MAX_WORKFLOW_THREADS`, which is `ReplayDriver.MAX_WORKFLOW_THREADS` (8). `answerQuery` defaults to `UNKNOWN_QUERY:<name>` and must not append.

## Ports, adapters, and idempotent receivers

### 8.17 Why is `engine-api` the port, and what may that jar contain?

*Difficulty: easy* · *Type: concept*

**Answer.** `engine-api` is a JDK-only module: `engine-api/pom.xml` has no libraries. JSON crosses the boundary as `String`. The package holds `StartWorkflowCommand`, snapshots, `Activity`, `ActivityContext`, `ActivityResult`, and the workflow task and command records under `com.workflowengine.api.workflow`. It must not contain `WorkflowDefinition`, JPA entities, Spring types, Jackson, or HTTP DTOs. The worker depends on `engine-api` and `workflow-sdk`. The engine depends on `engine-api` and must not depend on `workflow-sdk`.

**Follow-up.** `WorkflowExecutorPackageTest.runtimeAndHistoryBytecodeDoNotReferenceTheWorker` reads `runtime` and `history` class files as ISO-8859-1 and fails if they contain `com/workflowengine/worker`, `com/workflowengine/sdk`, or `activity/stub`.

### 8.18 Name the adapters around that port.

*Difficulty: easy* · *Type: implementation*

**Answer.** HTTP adapters are `com.workflowengine.web`: `WorkflowController` and the request records. They call application services and do not append history themselves. Kafka adapters are `KafkaTaskPublisher` (implements `TaskPublisher`) and the listeners `WorkflowTaskResultListener`, `ActivityResultListener`, `HeartbeatListener`, and `QueryResultListener`. On the worker, `WorkerActivityInvoker` calls `Activity.execute`, and `WorkflowTaskListener` calls a `WorkflowDecider`. `Activity.execute` is documented to run with no open workflow transaction.

### 8.19 `TaskPublisher` says publish after commit. Where is that boundary in code?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WorkflowExecutor.onWorkflowTaskCompleted` calls `tx.execute` to append, then the private method `afterCommit`, which calls `publisher.publishActivityTask` and `dispatchWorkflowTask`. `TransactionTemplate.execute` has already committed when it returns. A publish failure is logged and leaves the task outstanding for `RecoveryScanner`. There is no `visibility_task`-style row for Kafka. The broker is transport. History and `task_attempt` already record the outstanding token.

**Follow-up.** `WorkflowExecutor.run` itself appends nothing. Admission and the scanner submit it through `WorkflowDispatcher` onto a `workflow-` thread, and `run` only republishes work that history already shows.

### 8.20 How does admission act as an idempotent receiver?

*Difficulty: easy* · *Type: implementation*

**Answer.** `idempotencyKey` is required, 1..128 characters. `StartWorkflowService.start` inserts inside a `TransactionTemplate`. The unique index is `uq_workflow_instance_idempotency_key`. The INSERT winner returns `AdmissionResult.created = true` and is the only caller that submits `WorkflowExecutor`. A `DataIntegrityViolationException` whose message contains that index name reloads the row and returns `created = false` without submitting. HTTP then returns 200 with the existing snapshot. Concurrent posts are serialized by the unique index, so the test has to hit the violation path and not only a sequential read-then-insert.

### 8.21 How does the worker avoid running an activity twice for the same attempt?

*Difficulty: easy* · *Type: implementation*

**Answer.** `ActivityIdempotencyStore` in the worker database keys a finished attempt by `(workflowId, stepName, attempt)`. `TaskListener` loads that row before `Activity.execute`. A hit publishes the stored `ActivityCompletion` and does not call the stub. A miss executes outside the store's transaction, then `record` commits, then the listener publishes. Two threads can both miss; the primary key keeps one row and the loser publishes the winner. A crash after commit and before publish is repaired by the next delivery. A crash during execute, before commit, runs the activity again. That window is the remaining at-least-once gap.

**Follow-up.** `ActivityIdempotencyTest.secondDeliveryPublishesTheStoredResultWithoutExecuting` and `restartedWorkerReplaysTheStoredResult` prove it with Testcontainers Kafka, including a new worker process against the same worker database.

### 8.22 The engine can still see two completions for one activity. What does it treat as the idempotency key?

*Difficulty: hard* · *Type: internals*

**Answer.** Each outstanding attempt has a random task token in `task_attempt`, minted when the task is first routed for publish, inside a transaction that has fenced the shard. `WorkflowExecutor` discards a completion whose token is missing, unknown, stale, or already used, and appends nothing. The INFO line is `reason=token` and does not include the token value (`TaskAttempts` mint logs omit it too). A sticky redirect reuses the same attempt and the same token on the normal queue.

## Fencing, lease, and cache

### 8.23 What is the fencing token?

*Difficulty: medium* · *Type: internals*

**Answer.** `shard_lease.epoch` is the token. `V13__shard_ownership.sql` defines `shard_id`, `owner_id`, `epoch` (`BIGINT`, check `epoch >= 1`), and `leased_until`. `ShardOwnership.fence`, inside the append transaction, locks that row and throws `ShardNotOwnedException` when this process no longer holds the owner and epoch it acquired. The row lock is held until commit, so a new owner cannot land between the check and the append. A stale owner writes zero events, mints no task token, and leaves no `visibility_task`.

**Follow-up.** Acquiring, stealing, or releasing increments `epoch`. Renewal on the `shard-lease-` thread extends `leased_until` from the engine `Clock` and does not increment `epoch`. Another process with the same `owner_id` does not adopt a live epoch.

### 8.24 The renew call fails. What is this process allowed to append?

*Difficulty: hard* · *Type: scenario*

**Answer.** `renewOne` catches the failure, logs ERROR `shard renew failed`, and `dropEpoch` removes that shard from the local map before the method returns. The renew transaction rolls back. A failed tick (`safeTick`) clears every shard in that map. Later appends on this process fail `fence`. The `shard_lease` row is not released, so it stays until `leased_until` unless shutdown clears it. `TimeoutPoller`, `TimerPoller`, `RecoveryScanner`, heartbeats, and `activity_retry` promotion all no-op for a shard this process does not hold.

### 8.25 What does graceful shutdown do to the lease that a crash does not?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ShardOwnership.shutdown` is `@PreDestroy`. It stops the `shard-lease-` daemon (await up to 5 seconds, then `shutdownNow`) and, unless `crash` already ran, releases every shard it still holds: owner cleared, epoch incremented. A peer can acquire immediately. `crash` drops local ownership and does not release the rows, which is how tests simulate process death. Process death in production leaves the row until `leased_until`. The engine `Clock` decides whether a lease is live.

**Follow-up.** The local epoch map is guarded by a monitor that is never held across a database call, so an append that already has a connection cannot deadlock the pool against renewal. `fence` must run inside a transaction. `prepareAppend` must run with none open, because it commits its own.

### 8.26 How is `StickyHistoryCache` an LRU, and what does an entry contain?

*Difficulty: medium* · *Type: internals*

**Answer.** The worker component builds a `LinkedHashMap` with access-order `true` and `removeEldestEntry` when `size()` exceeds capacity. Capacity is `workflow.worker.sticky-cache-size`, default 1000, and values below 1 become 1. The key is the run id. The value is an immutable copy of `HistoryEvent`s. One `ReentrantLock` guards the map. The cache does not store a parked workflow thread. `put` stores a full history after a decision. `extend` appends a sticky partial only when the first new `eventId` is the cached last id plus one.

### 8.27 A sticky delivery misses the cache, or the event ids have a gap. Then what?

*Difficulty: medium* · *Type: scenario*

**Answer.** `extend` removes the stale entry and returns empty. The listener tells the engine. Inside a fenced transaction the engine republishes the same attempt on the normal queue with full history and appends nothing. The same redirect happens when the sticky schedule-to-start deadline passes (`workflow.matching.sticky-schedule-to-start-ms`, default 5000, engine clock), which `TimeoutPoller` selects when `ownsOrPrefers` is true. The redirect transaction still fences, so a process that does not hold the shard appends nothing. A child or continue-as-new run has a new id, so it does not reuse another run's entry.

**Follow-up.** Evicting the eldest execution is a miss on the next sticky task, repaired by that same normal-queue fallback. The SDK still starts the function from the first event of the expanded list, so a marker or a signal that lives only in the cached prefix stays at its command position.

## Boundaries the code refuses to cross

### 8.28 Why is there no XA between the engine database and the worker database?

*Difficulty: hard* · *Type: trade-off*

**Answer.** The repository forbids XA and two-phase commit. The engine database holds history. The worker database's application table is `activity_completion` (Flyway `V1` through `V3` also add `task_token` and `error_type`). `Activity.execute` runs with no engine transaction open. The worker commits its completion row, then produces to Kafka (`acks: all` in `application.yml`). The engine applies the result in its own transaction after the record arrives. A crash between those commits is recovered by redelivery and by `ActivityIdempotencyStore`, not by a distributed transaction. There is no Atomikos or JTA configuration in the modules.

### 8.29 Parent and child still commit together. How, without XA?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `LinkedExecutions` writes `CHILD_WORKFLOW_STARTED` and inserts the child run in one Postgres transaction. The child copies the parent's stored `shard_id` and does not recompute `floorMod(UUID.hashCode(), workflow.shard.count)`, so one `ShardOwnership.fence` covers both. The child's task token is minted later, when that task is first routed, so the parent's `@Version` still rises once and the child stays at 0. A transfer-task outbox was rejected because this transaction can fence only one lease. Splitting the parent event from the child insert would give up that crash rule.

**Follow-up.** Continue-as-new uses the same local transaction: close this run as `CONTINUED_AS_NEW`, admit a new run id on the same shard, tie them with `lineage_id`. Pending `workflow_timer` rows are deleted and are not copied. Signals already recorded stay on the closed run.

### 8.30 Why are `StartWorkflowService.start` and `WorkflowExecutor.run` not `@Transactional`?

*Difficulty: hard* · *Type: trade-off*

**Answer.** One transaction around admission and every activity would hold row locks and a database connection while stubs run, and a crash would roll back work the process had already shown to the client. `StartWorkflowService` opens a `TransactionTemplate` only for the insert. `WorkflowExecutor` documents that there is no class-level `@Transactional`. Each append is its own committed unit. `Activity.execute` sees no open workflow transaction. `WorkflowHistory.append` is `Propagation.MANDATORY` so a caller that forgot to open a transaction fails instead of opening a surprise one.

**Follow-up.** `PENDING` becomes `RUNNING` inside the transaction that completes the first workflow task, whatever commands that task returns. There is no separate instance-only `RUNNING` transaction. ORDER schedules its first activity in that same transaction, which is why the terminal versions stay 11, 3, and 11.

### 8.31 What anti-pattern is `stepInputJson`, and where is it pinned?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The engine does not chain step N-1 `output_json` into step N. `ActivityContext` documents `stepInputJson` as always null, and step `input_json` stays SQL `NULL`. Every activity receives `workflowInputJson` re-serialized from the instance input, the same JSON value for every step. On `COMPLETED`, instance `output_json` is the `WORKFLOW_COMPLETED` payload. For `ORDER` that is the function's return value, which is the last step's output. On `FAILED` and while the run is in flight, instance `output_json` is null.

### 8.32 `WorkflowDispatcher` has an in-memory inflight set. What failure does that set miss?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `submit` uses a `ConcurrentHashMap.newKeySet()` so the scanner in this process does not start a second `WorkflowExecutor.run` for an id already running here. The set is empty after a crash, so leftovers are submitted again. It is not a lease and not a lock across processes. Shard ownership is what stops a second engine from appending. An idempotent HTTP 200 must not call `submit` at all. The scanner, not that POST, resumes leftovers.

**Follow-up.** Same-process double-submit of an activity is a different mechanism: the task token and `ActivityIdempotencyStore`. Activity retry policy (Phase 23) is server-side on `activity_retry` and is not this inflight set. A null `RetryPolicy` is one attempt.

## SOLID, mapped to types

### 8.33 Which single-responsibility split is load-bearing for replay?

*Difficulty: medium* · *Type: concept*

**Answer.** `WorkflowHistory` appends and reads the log. `WorkflowProjection` turns one event into instance and step columns. `VisibilityIndexer` drains `visibility_task` into the list and is not on the request thread. Deciders must not read the projection. If projection code started deciding, a replay on the worker would diverge from what the engine stored. `CommandMatcher` stays a pure function with no repositories, which is why `CommandMatcherTest` can run without a database.

**Follow-up.** `com.workflowengine.timer` owns `workflow_timer` and is not history. The row is deleted when `TIMER_FIRED` is appended, when the run continues as new, or when it is terminated. `TimerPoller` is not `TimeoutPoller`.

### 8.34 What can you add without editing `CommandMatcher`, and what forces an edit?

*Difficulty: hard* · *Type: trade-off*

**Answer.** A new workflow type is a `WorkflowDefinition` bean plus a `WorkflowDecider`. The matcher is generic over command events, so `ORDER` and the test-only probe types share it. A new command kind (a new `HistoryEventType` that occupies a command position) requires `commandTypeOf` and `matches` to learn it, plus a projection case. That is a closed set on purpose: an unrecognized command must fail the task rather than be appended under a default branch. `MARKER_RECORDED` is the example of a command that occupies a position and does not close the run.

### 8.35 Where is interface segregation obvious, and where did the project keep one wider port?

*Difficulty: easy* · *Type: concept*

**Answer.** `Activity` has two methods: `name()` and `execute(ActivityContext)`. Stubs do not see Kafka, history, or the shard lease. `TaskPublisher` is wider on purpose: activity tasks, workflow tasks, queries, and heartbeat replies are one port because they share "publish after commit, wait for the broker ack, never log the token." Splitting them would duplicate the Kafka adapter without a second broker policy. `WorkflowDecider.answerQuery` has a default that rejects every query, so a decider with no handlers does not implement a second interface.

### 8.36 How does a dependency on `workflow-sdk` from the engine break the design even if the tests still boot?

*Difficulty: medium* · *Type: implementation*

**Answer.** The engine would then be able to call workflow code, clocks, or replay helpers while it appends. Decisions are supposed to arrive as `WorkflowCommand`s. `WorkflowExecutorPackageTest` reads the bytecode of every class next to `WorkflowExecutor` and `WorkflowHistory` and fails on `com/workflowengine/sdk`. The engine test classpath does include the worker, so a source import could compile in tests and still break the engine jar, which does not depend on that module. `engine/pom.xml` depends on `engine-api` at compile scope and on `worker` only with `test` scope.

**Follow-up.** The worker is the other direction of the same rule. It depends on `engine-api` and `workflow-sdk`, never on `engine`. A worker that imported `WorkflowExecutor` would be running the history writer inside the activity process.

### 8.37 The filter chain is small. What pattern is it, and what must stay in front?

*Difficulty: easy* · *Type: implementation*

**Answer.** `ApiKeyAuthFilter` is `@Order(Ordered.HIGHEST_PRECEDENCE)` and matches the prefix `/api/v1`. `BodySizeFilter` is `HIGHEST_PRECEDENCE + 1` and caps `/api/` POST, PUT, and PATCH at 65536 bytes. Auth runs first, so an anonymous oversized body is 401 and the body filter never reads it. That ordering is a chain of responsibility with a security constraint, not a place to put business rules. The credential is not logged. Details of the 401 body are in the deployment chapter.

### 8.38 Optimistic locking and the fence both exist. What does each one stop?

*Difficulty: hard* · *Type: internals*

**Answer.** `shard_lease.epoch` stops a stale owner, including one that still has a database connection, from appending. The pessimistic lock on the instance row serializes appends for one execution on the owner that passed the fence. `@Version` on `WorkflowInstanceEntity` catches a lost update if two transactions in the same process both dirtied the row. The project forbids `version = version + 1` in SQL. Every append changes `last_event_id`, so the version rises by one per append transaction. A visibility insert must not add another increment.

**Follow-up.** `GET`, a query, and an idempotent POST do not append and do not need the fence to succeed as a writer. A signal, cancel, or terminate for a shard this process does not hold returns 503 and does not try to acquire the shard.

### 8.39 What pattern is `RecoveryScanner`, and why is it not a second decider?

*Difficulty: medium* · *Type: concept*

**Answer.** It is a poller over durable state. On `workflow.recovery.interval-ms` (default 2000) it reads history and submits an execution to `WorkflowDispatcher` when `ShardOwnership.ownsOrPrefers` is true for that shard. A blank `workflow.shard.prefer` means every shard, so the default process considers all of them. `WorkflowExecutor.run` then fences and publishes onto the queue the matching row names, and appends nothing. A stale epoch publishes nothing. The same pass submits a due `activity_retry` row in `WAITING` for the holder to publish. The scanner does not choose the next activity. The workflow function does that when the worker decides the task.

### 8.40 Why keep `TimeoutPoller` and `TimerPoller` as two types?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `TimeoutPoller` fails activities past `deadline_at` or `heartbeat_deadline_at`, times out workflow tasks, promotes a due retry, and redirects an expired sticky delivery. `TimerPoller` appends `TIMER_FIRED` for a due `workflow_timer` row, deletes that row, and schedules a workflow task when none is outstanding. The scan uses `ShardOwnership.ownsOrPrefers`, and the write still calls `fence`, so a process that does not hold the shard leaves the row. Merging them would make a durable `Workflow.sleep` look like a start-to-close deadline. The fire time is the engine `Clock` stored at `TIMER_STARTED`, never the worker clock. A non-owner leaves the timer row in place, so a restart of the owner can still fire it once.

**Follow-up.** Moving the engine `Clock` in tests is how those deadlines are proved. `Thread.sleep` until `fire_at` is the flaky alternative the suite rejects. See the testing chapter.

## A few patterns people expect and will not find

### 8.41 Is there a unit-of-work object beyond the Spring transaction?

*Difficulty: medium* · *Type: concept*

**Answer.** The unit of work is the append transaction: fence, lock the instance, append at least one event, update the projection, enqueue visibility in `beforeCommit`, commit, then publish. `WorkflowExecutor` returns a `Dispatch` from the transactional lambda and publishes only after `tx.execute` returns. There is no custom `UnitOfWork` type and no session-per-request that includes the activity. Request-thread failures become HTTP errors. Executor-thread infrastructure failures log ERROR with `workflowId` and stop. They do not mark the step `FAILED`.

### 8.42 Why is `Workflow.getVersion` a marker command instead of a column on the instance?

*Difficulty: hard* · *Type: trade-off*

**Answer.** A column would tell the latest code which branch to take, and replay of an old history would take the new branch and fail `CommandMatcher` as `NON_DETERMINISTIC`. The marker is an event. `Workflow.getVersion` emits `RECORD_MARKER` only when the next recorded command is that marker, or when replay is past recorded commands, in which case it records `maxSupported`. History from before the call returns `Workflow.DEFAULT_VERSION` (`-1`) and emits no command, so later commands keep their positions. A version outside the range fails the task with `UNSUPPORTED_VERSION` and leaves the execution open. The deployed `OrderWorkflowImpl` does not call `getVersion`, so ORDER terminal versions stay 11, 3, and 11.

**Follow-up.** The marker is appended in the same workflow-task completion as the commands around it, so it does not add an extra `@Version` increment. `OrderChange` can deploy `VersionedOrderWorkflow` for a test. The change id used in those tests is the one `OrderChange` exposes, stored in `step_name`.

### 8.43 Queries are a read. Why are they still a port on `TaskPublisher`?

*Difficulty: medium* · *Type: implementation*

**Answer.** `POST /api/v1/workflows/{id}/queries/{name}` publishes `workflow.queries.<queue>` with full history and waits `workflow.query.timeout-ms` (default 3000). No answer is 504 (`QueryTimeoutException`). A publish failure is 503 (`QueryUnavailableException`). The handler runs after replay and must not call `Workflow`. The call appends nothing, takes no shard lease, and may run on any server. Query results use a per-owner consumer group so the process that is waiting receives the reply. That is a request-reply adapter over the same broker, not a second history.

### 8.44 What does "hexagonal" mean in the package map, in one pass around a start request?

*Difficulty: easy* · *Type: concept*

**Answer.** `WorkflowController` (adapter) calls `StartWorkflowService` (application). That service asks `WorkflowDefinitionRegistry` (domain) and writes through `WorkflowHistory` (history port to Postgres). After commit, `WorkflowDispatcher` submits `WorkflowExecutor`, which publishes through `TaskPublisher`. The worker's `WorkflowTaskListener` is the other adapter. Domain and history packages do not reference `com.workflowengine.worker` or `com.workflowengine.sdk`. Web is not named `.api`, because `com.workflowengine.api` is the JDK module.

**Follow-up.** `engine/code-flow.md` is the picture of that path. A change to a class's thread, transaction, or the next call is supposed to update that file in the same change. The diagram is a document, not a runtime.

### 8.45 Which classic pattern is closest to `CommandMatcher`, and which part did the project leave out?

*Difficulty: medium* · *Type: trade-off*

**Answer.** It is a pure interpreter over two lists: recorded command events and the worker's command list. It does not execute commands, does not persist, and does not retry. Execution of the extension is `WorkflowExecutor` after `Accepted`. Leaving side effects out of the matcher is what makes a non-deterministic completion append zero command events. A matcher that appended as it compared would have to undo earlier commands in the same list when command `i + 1` disagreed.
