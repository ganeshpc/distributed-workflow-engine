# 1. Architecture and concepts

This chapter is the system-design interview for the repository: what the product is, how history, replay, and tasks fit together, and which phases actually shipped. Answers name the types and tables in this tree. Deeper failure write-ups live in [failure and recovery](../final-architecture/07-failure-and-recovery.md) and [decisions](../final-architecture/08-decisions.md).

## Product shape

### 1.1 What does this repository own, and what does it refuse to own?

*Difficulty: easy* · *Type: concept*

**Answer.** It is a Temporal-style durable execution engine: Java 21, Spring Boot 4.1.1 (BOM import, parent is not `spring-boot-starter-parent`), PostgreSQL 16, Kafka as transport, Flyway, Testcontainers. The Maven reactor `com.workflowengine:distributed-workflow-engine:0.1.0-SNAPSHOT` has four modules: JDK-only `engine-api`, `workflow-sdk` (depends on `engine-api`, Jackson, and SLF4J, and not on `engine`), `worker`, and `engine`. The engine owns orchestration history and scheduling. It does not own orders, inventory, payments, shipments, or notifications. Stubs return canned JSON. Business tables are not part of the engine schema.

**Follow-up.** Why must `engine` not depend on `workflow-sdk`? The worker decides by replaying workflow code. The engine appends history, publishes tasks, and matches commands. `WorkflowExecutorPackageTest` checks that `runtime` and `history` bytecode does not reference `com.workflowengine.worker` or `com.workflowengine.sdk`. A dependency the other way would let the history service execute user workflow code.

### 1.2 Why keep four modules instead of one Spring Boot process?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `engine-api` is the wire contract: JDK types only, JSON as `String`, no Spring, JPA, Jackson, Kafka, or Lombok. The worker depends on `engine-api` and `workflow-sdk` and never on `engine`, so a worker process cannot open the history database through engine repositories. The engine must not depend on the SDK, so replay stays on the worker. Splitting into five business microservices plus gRPC was an explicit refusal in `docs/architecture.md`. Kafka is already the task carrier. Phase 5 shipped one worker process, and Phase 15 task queues are how more workers subscribe.

**Follow-up.** What would a fifth service have to justify? A worker that owns its own service data. Phase 8 (split workers) is not planned. Phase 15 already lets any number of worker processes subscribe to the topics for the queues they serve.

### 1.3 How would you compare this design with running Temporal?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The destination is the same shape: event-sourced history, deterministic replay, task queues, durable timers, signals, queries, a worker SDK, visibility, and shards. Temporal splits frontend, history, and matching into separate services and often uses mTLS plus an authorizer. This tree is one engine process that fences history with `shard_lease`, one worker process, Postgres as the history store, and Kafka as the carrier. Matching state (`task_attempt`, `workflow_sticky`, `activity_retry`) lives in the same database as history. Compose runs one engine replica. Namespaces, retention, archival, Kafka SASL, extra Compose replicas, and CI are design-only in `docs/production.md`.

### 1.4 Why is Kafka transport and not the source of truth?

*Difficulty: medium* · *Type: trade-off*

**Answer.** A task or a result can be delivered more than once, or not at all, until something republishes it. The ordered record of an execution is `workflow_event`, written in a local Postgres transaction. `KafkaTaskPublisher` sends only after that transaction commits and waits up to 10 seconds for the broker ack (`acks: all`). A failed publish is logged. The row stays outstanding and `RecoveryScanner` republishes it. There is no outbox table and no XA. Making Kafka the log of record was refused because the engine would then have two histories to reconcile.

**Follow-up.** What replaced the outbox? The recovery scanner reads history and the matching row and republishes the outstanding task for a shard this process holds. That is the single republish path. A second publish path beside it is out of spec.

### 1.5 Which production concerns are specified and not built?

*Difficulty: easy* · *Type: concept*

**Answer.** `docs/production.md` describes namespaces, history retention and archival, more than one Compose replica, CI, Kafka authentication, and Phase 11 metrics. None of those are in this tree. What Phase 22 did ship is `ApiKeyAuthFilter` on `/api/v1`, TLS terminated by Caddy at `127.0.0.1:8443`, and DML-only runtime roles. Phase 11 (Micrometer, tracing, an optional UI) is still planned. Structured logs and health-only actuator are what exists. Do not set `replicas` above 1 in `docker-compose.yml`.

## History, projection, and admission

### 1.6 What is the source of truth, and what is the projection?

*Difficulty: easy* · *Type: concept*

**Answer.** `workflow_event` is the source of truth. `workflow_instance` and `workflow_step` are a projection that `WorkflowProjection` updates in the same transaction as each event. `GET /api/v1/workflows/{id}` is a point read of that projection, steps ordered by `position`. Nothing that decides the next command reads the projection. The worker replays `HistoryEvent`s. `WorkflowHistory.append` and `persist` are the writers, both `@Transactional(MANDATORY)`. Later events use `append`. Admission and a new continue-as-new run insert their first events with `persist`.

**Follow-up.** Why keep the projection at all? Clients poll `GET` and should not replay history to learn `status` and `currentStep`. The projection is a read model maintained in the append transaction, so a committed event and the rows `GET` returns commit together. See [the data model](../final-architecture/03-data-model.md).

### 1.7 Why can the visibility list disagree with GET by id?

*Difficulty: easy* · *Type: concept*

**Answer.** `GET /api/v1/workflows` reads `workflow_visibility`, filled later by `VisibilityIndexer` from `visibility_task` rows. `enqueue` runs from `append` and `persist`, after `ShardOwnership.fence`. A later call in the same transaction replaces that workflow's snapshot, and `beforeCommit` inserts one `visibility_task` per workflow. The indexer runs on a `visibility-` thread and drains only shards this process holds, so the list can lag history. The point read does not. The list accepts `type`, `status`, `startTimeFrom` (inclusive), `startTimeTo` (exclusive), `pageSize` 1..100 (default `VisibilityQuery.DEFAULT_PAGE_SIZE` 100), and an opaque `nextPageToken`. It does not return input, output, or the idempotency key.

### 1.8 Where is "append-only" actually enforced?

*Difficulty: hard* · *Type: internals*

**Answer.** Java treats `workflow_event` as append-only: `WorkflowHistory` inserts rows and the design says not to update or delete them. The database role does not. `engine/src/main/resources/db/engine-privileges.sql` grants `SELECT, INSERT, UPDATE, DELETE` on tables the migrator creates, via `ALTER DEFAULT PRIVILEGES FOR ROLE workflow_migrator`. `workflow_event` is one of those tables (`V5__workflow_event.sql`). `V14` revokes `workflow_runtime` only on `flyway_schema_history`. A leaked runtime password can rewrite history. It cannot `CREATE` or `DROP`. The primary key is `(workflow_instance_id, event_id)` with `event_id >= 1`.

**Follow-up.** What would a real append-only grant look like? `INSERT` and `SELECT` on `workflow_event`, and no `UPDATE` or `DELETE`, granted per table rather than by default privileges. The project chose default privileges so a later migration's new table stays writable without editing the init script. That choice is documented as the cost in `docs/production.md`.

### 1.9 Why is workflow input re-serialized, and why is step input always null?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Every activity receives `workflowInputJson` re-serialized from `workflow_instance.input_json`, so every step sees the same JSON value. Tests must not compare that string to the raw POST bytes, because JSONB re-serializes. `stepInputJson` is always null and step `input_json` stays SQL `NULL`. The engine does not chain step N-1 `output_json` into step N. On instance `COMPLETED`, `output_json` is the `WORKFLOW_COMPLETED` payload, which for `ORDER` is the last step's output. On `FAILED` and while in flight, instance `output_json` is null.

**Follow-up.** Where does data flow between activities, then? Through the workflow function. `OrderWorkflowImpl` can pass a previous result into the next call only if the function does so. The shipped function ignores the input and does not thread outputs. That choice keeps the projection from becoming a second workflow language.

### 1.10 What does admit-then-run guarantee about the HTTP response?

*Difficulty: easy* · *Type: concept*

**Answer.** `StartWorkflowService.insert` commits the instance as `PENDING`, `version` 0, `current_step` null, five forward steps `PENDING` at `attempt` 0, plus `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED` (attempt 1). The row is inserted once, still at version 0. HTTP returns `201`, `Location: /api/v1/workflows/{id}`, and that in-memory admit snapshot. The service does not reload after submit, so a fast executor cannot change the `201` body. Only the INSERT winner calls `WorkflowDispatcher.submit`. There is no `?wait=` flag. Clients poll `GET`.

**Follow-up.** What does the loser of a concurrent POST see? A unique violation on `uq_workflow_instance_idempotency_key` reloads the existing row, returns `200` and `AdmissionResult.created == false`, and does not submit the executor. The key is required, 1..128 characters. A missing or too-long key is `400`. An existing key is returned even when this process holds no shard. A new key when it holds none is `503`.

### 1.11 Why is each transition its own transaction?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `StartWorkflowService` and `WorkflowExecutor` open transactions with `TransactionTemplate`. They do not put `@Transactional` on a method that both writes workflow state and invokes an activity or waits for Kafka. `Activity.execute` runs in the worker with no open engine transaction. A crash leaves the last committed event. The scanner republishes from that record. One transaction around admission and every invoke would hold row locks across worker time and would roll back completed steps when a later step failed. Publish runs in `afterCommit`.

## The decision loop

### 1.12 What is a workflow task?

*Difficulty: easy* · *Type: concept*

**Answer.** A workflow task is one turn of the decision loop: the engine has appended `WORKFLOW_TASK_SCHEDULED` and, after commit, published a `WorkflowTask` so a worker can replay history and return commands. Identity is `(workflowId, scheduledEventId, attempt)`. Since Phase 15 the completion must also present the task token stored in `task_attempt`. At most one workflow task is outstanding per execution. There is no `WORKFLOW_TASK_STARTED` event. The timeout counts from `workflow_task_dispatch_at` plus `workflow.workflow-task.timeout-ms` (default 10000).

**Follow-up.** Why skip a started event? Recording a start would append an event on every task and change the `@Version` counts. A task that waits in Kafka behind a busy worker can therefore time out before a worker sees it. Sticky delivery has a separate schedule-to-start timeout, and that timeout appends nothing.

### 1.13 Walk the loop from an external event to the next command.

*Difficulty: medium* · *Type: concept*

**Answer.** An activity result, a child result, `TIMER_FIRED`, `WORKFLOW_SIGNALED`, or `WORKFLOW_CANCEL_REQUESTED` is an external event. The append schedules `WORKFLOW_TASK_SCHEDULED` when none is outstanding. After commit the owner publishes `workflow.tasks.<queue>` (`workflow.tasks.order-workflows` for `ORDER`, or the worker's sticky queue). `WorkflowTaskListener` replays through `OrderWorkflowImpl` and returns every command on `workflow.task.results`, echoing the token. `CommandMatcher` accepts a prefix that matches recorded command events and appends only the extension, in the same transaction as `WORKFLOW_TASK_COMPLETED`. New activity tasks are published after that commit. The loop ends when an accepted command closes the run. Details are in [flows](../final-architecture/05-flows.md).

### 1.14 A signal arrives while a workflow task is already outstanding. What is recorded, and when does the function see it?

*Difficulty: hard* · *Type: scenario*

**Answer.** `POST /api/v1/workflows/{id}/signals/{name}` still appends `WORKFLOW_SIGNALED` when this process holds the shard (`202`). It does not start a second workflow task. The outstanding task's completion appends a follow-up `WORKFLOW_TASK_SCHEDULED` because an event arrived after the task's scheduled event. The next replay sees the signal in history order, at a yield (`Workflow.await`, an activity, a sleep, or a child wait). If the completion itself is rejected, the signal remains in history and the retry of the task can see it. A signal to a closed run, including `CONTINUED_AS_NEW`, is `409` when the owner handles it. A non-owner is `503` and appends nothing.

**Follow-up.** What if the signal is the event that finds no task outstanding? The signal transaction itself appends `WORKFLOW_TASK_SCHEDULED`. Losing that publish is the scanner's job, not a second signal.

### 1.15 Why can `RUNNING` with every forward step `COMPLETED` be a legal state?

*Difficulty: medium* · *Type: internals*

**Answer.** Since Phase 14 the last activity result and the instance close are two transactions. The result appends `ACTIVITY_COMPLETED` and, when idle, `WORKFLOW_TASK_SCHEDULED`. The instance stays `RUNNING` while that closing workflow task is outstanding. The next accepted completion appends `WORKFLOW_COMPLETED` (or `WORKFLOW_FAILED` / `WORKFLOW_CANCELED`) and closes the projection. A crash in that gap is an outstanding workflow task, which the owner republishes. It is not a stuck saga that needs a special closer.

### 1.16 What are the command events, and which of them close the run?

*Difficulty: easy* · *Type: concept*

**Answer.** `CommandMatcher.commandTypeOf` treats these as command events: `ACTIVITY_SCHEDULED`, `TIMER_STARTED`, `MARKER_RECORDED`, `CHILD_WORKFLOW_STARTED`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `WORKFLOW_CANCELED`, and `WORKFLOW_CONTINUED_AS_NEW`. `WorkflowCommand.closesWorkflow()` is true for `COMPLETE_WORKFLOW`, `FAIL_WORKFLOW`, `CONTINUE_AS_NEW`, and `CANCEL_WORKFLOW`. A marker, a timer start, and a child start occupy a command position and leave the run open. Signals, timer firings, cancel requests, activity results, and `WORKFLOW_TERMINATED` are external events. The worker does not emit them as commands. `WORKFLOW_TERMINATED` closes immediately and schedules no workflow task.

## Replay, activities, and sticky workers

### 1.17 What must workflow code avoid, and where does that work go?

*Difficulty: easy* · *Type: concept*

**Answer.** A workflow function is deterministic. It must not read a clock, draw a random value, or do I/O. `Workflow.sleep` sends a duration. The engine `Clock` computes `fire_at` when it appends `TIMER_STARTED`. Side effects belong in activities. The function runs on a `workflow-sdk-` thread from a pool of `WorkflowRuntime.MAX_WORKFLOW_THREADS` (8) and is given only the task history. `WorkflowRuntime` does not read a clock either. An unexpected exception fails the workflow task (`WORKER_FAILURE`) and does not close the execution.

**Follow-up.** Why re-run the function instead of storing a call stack? The recorded commands are the checkpoint. Replay reconstructs local variables by executing the same code against the same history. That is how a new worker process, or a sticky cache miss, can continue an execution without a serialized thread. The cost is that the code path must stay aligned with history. Version markers are how a later binary does that.

### 1.18 How does command matching decide, in one pass?

*Difficulty: medium* · *Type: internals*

**Answer.** `CommandMatcher.match` filters history to command events, then requires command `i` to match recorded command event `i`. A shorter command list, a null command, or a mismatch returns `Rejected` with `NON_DETERMINISTIC`. The worker returns every command from the beginning, including ones history already records. Only the extension past the recorded prefix is new. A match on the prefix plus a valid extension returns `Accepted` with those new commands. The timer fire time is not part of the comparison. See [history and commands](../final-architecture/04-history-and-commands.md).

**Follow-up.** What does a rejection append? `WORKFLOW_TASK_FAILED` with `NON_DETERMINISTIC`, `BAD_COMMAND`, `UNSUPPORTED_VERSION`, or `WORKER_FAILURE`, then `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`. Nothing for the commands. The execution stays open. Rejections never close it.

### 1.19 Which command fields are compared, and which are ignored on purpose?

*Difficulty: hard* · *Type: internals*

**Answer.** An activity matches on name only (`SCHEDULE_ACTIVITY` versus `ACTIVITY_SCHEDULED`). A timer matches on timer id and duration (`START_TIMER` versus `TIMER_STARTED`); `fire_at` is the engine clock and is not compared. A marker matches change id (`workflow_event.step_name` / `HistoryEvent.activityName()`) and version (`attempt`). A child matches type and child id (`related_workflow_id`). Complete, fail, cancel, and continue-as-new match on type. Heartbeat timeout and `RetryPolicy` ride on the schedule command and are not compared. Changing them on replay would still match the activity name, which is a real limit of this matcher.

**Follow-up.** What makes an extension `BAD_COMMAND`? A null command, a command after a closing command, a second schedule of the same activity name, a second start of the same timer id, or a second start of the same child id. `closesWorkflow()` on a complete, fail, cancel, or continue-as-new sets the closed flag for anything after it.

### 1.20 What is a task token, and what does a completion without the live one do?

*Difficulty: easy* · *Type: concept*

**Answer.** Each outstanding attempt has one row in `task_attempt`. The primary key is a random UUID string, not derived from the workflow id. The task carries that token. The completion must send it back. The owner fences the stored shard first, then loads the row. An unknown token, including a missing one, returns after the fence and appends nothing. A known token applies only when its kind, workflow, scheduled event, and attempt are the outstanding attempt. A stale or reused token appends nothing and leaves `@Version` unchanged. The token is not logged at INFO.

### 1.21 What is sticky execution, and what does the worker cache?

*Difficulty: medium* · *Type: concept*

**Answer.** After a workflow-task completion the worker names its sticky queue (`workflow.worker.sticky-queue`, default `sticky-worker-1`). The next workflow task for that same run goes there with only the events after `workflow_sticky`'s last seen event id. `StickyHistoryCache` is an LRU keyed by run id, default capacity 1000 (`workflow.worker.sticky-cache-size`). It stores history only. It does not keep a parked workflow thread. The listener appends the new events to the cached prefix, and `WorkflowRuntime.decide` replays that full list from the first event. A marker, timer, signal, cancel request, or child event in either part stays at its command position.

**Follow-up.** Why not pin the workflow thread in memory the way some Temporal workers do? A pinned thread would make the next task cheaper and would also pin a thread and a heap of locals to one process. This SDK starts the function from the first event of every task. Stickiness only avoids shipping the prefix over Kafka. A new run id does not reuse another run's cache entry.

### 1.22 The sticky worker misses its cache, or the schedule-to-start deadline passes. What is appended?

*Difficulty: medium* · *Type: scenario*

**Answer.** Nothing. `TaskAttempts.forceNormal` runs only inside a transaction that has fenced the execution's stored shard. The same attempt is republished on the normal queue with full history. The deadline is `workflow.matching.sticky-schedule-to-start-ms`, default 5000, measured on the engine clock. A non-owner does not redirect and does not mint a token. A workflow task has no stored decision. A redelivery is decided again. A cache miss does not call `OrderWorkflowDecider`. The `(workflowId, step, attempt)` completion store is the activity path, in `activity_completion`.

### 1.23 Where is exactly-once, and where is at-least-once?

*Difficulty: hard* · *Type: concept*

**Answer.** Workflow decisions are once-only because they are history events matched by position. A duplicate completion with a dead token appends nothing. Activities are at-least-once. The worker table `activity_completion` (worker database, not the engine database) has primary key `(workflow_id, step_name, attempt)`. A hit publishes the stored result and skips `execute`. Two deliveries that both miss may both execute. The primary key keeps one row. A crash before that commit can execute again. Effectively-once for a finished attempt is at-least-once delivery plus that idempotent store. Stubs are still canned JSON, so the remaining window is visible and not papered over.

## Timers, signals, queries, and versions

### 1.24 How does `Workflow.sleep` become a durable timer?

*Difficulty: medium* · *Type: implementation*

**Answer.** `Workflow.sleep` records `START_TIMER`. The timer id is the count of timers this replay has started, beginning at `"1"`, so the same code path produces the same id. The engine appends `TIMER_STARTED` with `fire_at` from its `Clock` (never the worker clock) and inserts a `workflow_timer` row (Flyway `V9__timers.sql`). `TimerPoller` (`workflow.timer.interval-ms` default 1000, `batch-size` 100) appends `TIMER_FIRED` once, deletes that row, and schedules a workflow task when none is outstanding, only for a stored shard this process owns or prefers. A non-owner leaves the row. A restart of the owner fires a row that is still there and cannot fire it twice.

**Follow-up.** Why is `TimeoutPoller` not the durable timer? It times out activities (including a due heartbeat), times out workflow tasks, promotes a due activity retry, and redirects an expired sticky delivery. A durable timer is user workflow time, stored in `workflow_timer`, and fired as history. Mixing them would make a sleep look like a failed activity.

### 1.25 What does a client signal change, and what does a query change?

*Difficulty: easy* · *Type: concept*

**Answer.** A signal appends `WORKFLOW_SIGNALED` (name and JSON body) when this process holds the shard: `202` accepted, `404` unknown, `409` when the owner sees a closed run including `CONTINUED_AS_NEW`, `503` when this process does not hold the shard. The body is not logged at INFO. A query publishes `workflow.queries.<queue>` with full history and waits `workflow.query.timeout-ms` (default 3000). `QueryDispatcher` appends nothing, takes no shard lease, and may run on any server. No answer is `504` (`QueryTimeoutException` → body `Gateway Timeout`). A publish failure is `503` (`QueryUnavailableException`). Both routes require the same bearer token as start.

**Follow-up.** Why may a query run on a non-owner? It does not append, so the fence would only add a failure mode. The reply uses a per-owner consumer group (`workflow-engine-query-results-<owner>`) so the process that is waiting receives the reply. A query of a parent parked on a running child answers from that replay.

### 1.26 What must a query handler and a signal handler not do?

*Difficulty: easy* · *Type: concept*

**Answer.** Both must not call `Workflow`. A query runs after replay (`WorkflowRuntime.query`) and reads fields the function set before it parked or returned. A handler that calls `Workflow` fails the query (`QUERY_MUTATION`). The failure is not a history event. `@SignalMethod` runs at yield points in history order. A signal handler that schedules an activity would issue a command from a stack the next replay might not reproduce the same way. The workflow function is the only place that records commands.

### 1.27 How do version markers let new code replay old history?

*Difficulty: hard* · *Type: concept*

**Answer.** `Workflow.getVersion(changeId, minSupported, maxSupported)` looks only at the next command position. If replay is past recorded commands, it records `maxSupported` as `RECORD_MARKER` and does not park. If the next recorded command is a marker for that change id, it returns that version and emits the same command. If the next command is anything else, history was written before this call existed: it returns `Workflow.DEFAULT_VERSION` (`-1`) and emits nothing, so later commands stay aligned. A second call with the same change id in one replay returns the first result and does not emit another marker. `Workflow.patched` is `getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION`.

**Follow-up.** What if the recorded version is outside `[minSupported, maxSupported]`? The SDK throws `UnsupportedWorkflowVersion`. The engine fails the workflow task with `UNSUPPORTED_VERSION` and detail `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`. The execution stays open. The marker is appended in the same workflow-task completion that first records it, so it does not add an extra `@Version` increment. The deployed `OrderWorkflowImpl` does not call `getVersion`, so terminal versions stay 11, 3, and 11. `OrderChange` can deploy `VersionedOrderWorkflow` for a test.

### 1.28 Why are the marker's change id and version stored in `step_name` and `attempt`?

*Difficulty: hard* · *Type: internals*

**Answer.** `MARKER_RECORDED` has no projection step. `WorkflowProjection.apply` returns null for it, so `WorkflowHistory.prepare` takes the else branch: `step_name` is `event.activityName()` (the change id) and `attempt` is `event.attempt()` (the version). `HistoryEvent` exposes those same fields, and `CommandMatcher.matches` compares `recordMarker().changeId()` to `activityName()` and `recordMarker().version()` to `attempt()`. There is no dedicated marker column. The projection ignores the event: no status change, and the run stays open. Change ids are 1..64 characters.

## Children, continue-as-new, cancel, and terminate

### 1.29 What is a child workflow here, and why does it stay on the parent's shard?

*Difficulty: hard* · *Type: trade-off*

**Answer.** `Workflow.executeChild` parks on `START_CHILD_WORKFLOW`. `LinkedExecutions.startChild` appends `CHILD_WORKFLOW_STARTED` and admits the child in the same Postgres transaction, with `task_queue` copied from the child type's definition. The new run stores the parent's `shard_id` and does not recompute `floorMod` of the new id, so one fence covers the parent event, the new run, both visibility tasks, and a later child-close. A child whose id would hash onto another shard still completes on the parent's owner. The child's task token is minted when that task is first routed for publish, not inside the parent's dirty transaction, so the parent's `@Version` rises once and the child stays at 0. A transfer-task outbox was rejected because that transaction can fence only one lease.

**Follow-up.** What is the child's idempotency key? `child:<parent id>:<scheduled event id>:<command index>`. A crash before commit leaves neither the parent event nor the child. A crash after commit leaves both. `LinkedExecutions.notifyParent` throws if the shards differ. `COMPLETED` on the child becomes `CHILD_WORKFLOW_COMPLETED`. `FAILED` and `COMPENSATED` become `CHILD_WORKFLOW_FAILED`. The related id is the child's `lineage_id`.

### 1.30 What does continue-as-new reset, and what does it leave on the closed run?

*Difficulty: medium* · *Type: concept*

**Answer.** `Workflow.continueAsNew` throws `ContinueAsNew` (an `Error`) and closes the run as `CONTINUED_AS_NEW`. `LinkedExecutions.continueAsNew` admits a new run id on the same shard in that transaction. The idempotency key is `can:<closed run id>`. `lineage_id` stays the first run's id. `GET /api/v1/workflows/{id}` returns that run only, with `continuedWorkflowId` and `continuedFromWorkflowId`. The new history is `WORKFLOW_ADMITTED` plus `WORKFLOW_TASK_SCHEDULED`. Pending timers are deleted and are not copied. Signals already recorded stay on the closed run. `workflow_sticky` and `StickyHistoryCache` are keyed by run id and are not copied.

**Follow-up.** Why throw an `Error` rather than return? The function must not keep running after the decision to continue. `ContinueAsNew` is in the set of exceptions the SDK treats as a close, alongside `WorkflowFailure` and `CanceledFailure`. Any other exception fails the workflow task and leaves the execution open.

### 1.31 How does cancellation differ from termination?

*Difficulty: medium* · *Type: concept*

**Answer.** `POST /api/v1/workflows/{id}/cancel` appends `WORKFLOW_CANCEL_REQUESTED` when this process holds the shard: `202` the first time, `200` when a cancel is already pending (nothing appended), `409` when the owner sees a closed run including `CONTINUED_AS_NEW`, `404` unknown, `503` from a non-owner. The SDK throws `CanceledFailure` at the next activity, sleep, await, or child wait so `OrderWorkflowImpl` can compensate inside `Workflow.runDetached` and close with `CANCEL_WORKFLOW`, which projects as `CANCELED`. `POST .../terminate` appends `WORKFLOW_TERMINATED` and closes as `TERMINATED` immediately (`202`). Workflow code does not run. That transaction deletes `workflow_timer` and `activity_retry` rows for the run. A late activity result appends nothing. Spelling is `CANCELED` (one L). There is no `TIMED_OUT` status.

**Follow-up.** What does a running child see? Parent close policy is abandon, including cancel, terminate, and continue-as-new. The child history gains no `WORKFLOW_CANCEL_REQUESTED` and no `WORKFLOW_TERMINATED`. Terminate of that parent fences the shared shard once and does not write the child. The current run of a continue-as-new chain is addressed by its own id.

### 1.32 A parent is parked on a child, and the client cancels the parent. Which run closes?

*Difficulty: hard* · *Type: scenario*

**Answer.** The parent observes `WORKFLOW_CANCEL_REQUESTED` at the child wait, because the result is not yet recorded. It closes as `CANCELED` and abandons the child. The child keeps running on the same shard, with its own history and its own task token. Querying the parent while it is still parked, before the cancel is applied, answers from that replay and appends nothing. Querying after the parent has closed is a query of a closed execution: the handler still runs on replay, and history is unchanged by the query itself.

## Heartbeats, retries, visibility, and shards

### 1.33 Where do heartbeats live, and why are they absent from history?

*Difficulty: medium* · *Type: trade-off*

**Answer.** An activity calls `ActivityHeartbeats.heartbeat` on the worker thread. The worker publishes `ActivityHeartbeat` on `activity.heartbeats`, keyed by the activity task token, on both the sticky and the normal delivery path, and waits up to `workflow.heartbeat.timeout-ms` (default 5000) for `activity.heartbeat.results`. Only the owner records one, on `activity_retry` (`last_heartbeat_at`, `heartbeat_details`) and moves `workflow_step.heartbeat_deadline_at`. History is not appended and `@Version` does not change. A missed heartbeat fails the attempt with `HEARTBEAT_TIMEOUT` on that owner. When the policy is exhausted the history event is still `ACTIVITY_TIMED_OUT` with that error string. `ORDER` sends no heartbeat timeout, so its versions stay 11 / 3 / 11.

**Follow-up.** Why keep heartbeats out of `workflow_event`? A heartbeat can arrive many times per attempt. Writing each one would grow history, bump `@Version`, and force a workflow task. Progress is matching state. The workflow function sees only the final activity event. A heartbeat after cancel reports `cancelRequested` when `cancel_requested` is set or the execution is already closed.

### 1.34 What does a null `RetryPolicy` mean, and what does history record when a policy is set?

*Difficulty: medium* · *Type: concept*

**Answer.** A null policy means one attempt. `ActivityRetries.open` still inserts `activity_retry` and stores `maximumAttempts` 1, which is what `ORDER` sends (`ActivityOptions.startToClose` only, timeout `OrderWorkflow.ACTIVITY_TIMEOUT`, 5 minutes). History records only the final `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, or `ACTIVITY_TIMED_OUT`, with the attempt that produced it. A policy that allows another attempt moves the same row to `WAITING` and appends nothing until the final outcome. `maximumAttempts` counts the first attempt. Zero means no cap. `nonRetryableErrorTypes` stop the schedule immediately. A `WAITING` row survives restart and is published by the owner. A non-owner leaves it. Promotion does not append, so `@Version` does not change.

**Follow-up.** How is the backoff computed? After attempt 1 the delay is `initialIntervalMillis`. After each later failure the delay is the previous delay times `backoffCoefficient` (at least 1), capped at `maximumIntervalMillis`. `ActivityRetries.backoffMillis` implements that. The workflow-task retry backoff (`retry-initial-backoff-ms` 1000, doubled, cap 60000, attempt 1 waits 0) is a separate clock.

### 1.35 How does the visibility index stay "correct enough" without a high-water mark?

*Difficulty: hard* · *Type: internals*

**Answer.** There is no high-water mark. A task that commits later is still applied. `VisibilityIndexer` upserts `workflow_visibility` only when the task's `event_id` is newer than the row, then deletes the task. An older `event_id` does not overwrite a newer row. The upsert does not change `@Version`, because it does not touch `workflow_instance`. The index copies `task_queue` from the instance and `parent_workflow_id` when the run is a child. `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are indexed as terminal, with a close time. A timer-only or signal-only run is indexed the same way. Two servers do not race: each drains `visibility_task` only for shards it holds (`FOR UPDATE SKIP LOCKED` inside that set).

### 1.36 How is `shard_id` chosen, and when is the hash ignored?

*Difficulty: hard* · *Type: implementation*

**Answer.** `workflow.shard.count` defaults to 16 and stays fixed for the life of the database. An HTTP start stores `shard_id = floorMod(UUID.hashCode(), count)` (`ShardOwnership.shardOf`). `floorMod` is required because `UUID.hashCode` can be negative. `workflowIdOnHeldShard` draws ids until the shard is one this process holds. Later appends fence the stored value. They do not recompute the hash. A child or a continue-as-new run copies the parent's stored shard and may disagree with the hash of its own id. A hot parent therefore pins its children and continued runs to its shard. That was accepted so the parent event and the new run can commit under one lease.

**Follow-up.** What does a blank `workflow.shard.prefer` mean? `ShardOwnership.parsePrefer` returns every shard id. That is what Compose and the single-process tests do. A non-blank value is a list or inclusive ranges. A server that holds nothing returns `503` for a new idempotency key.

### 1.37 What is `shard_lease.epoch`, and how is it different from `@Version`?

*Difficulty: medium* · *Type: concept*

**Answer.** `shard_lease` has one row per shard: `owner_id`, `epoch`, and `leased_until` (`V13__shard_ownership.sql`). `epoch` starts at 1 (`chk_shard_lease_epoch` requires `epoch >= 1`) and increases when a server acquires, steals, or releases the shard. It is the fencing token, analogous to Temporal's range id. It is not JPA `@Version`. `@Version` exists only on `WorkflowInstanceEntity.version`. Renewal on the `shard-lease-` thread (`workflow.shard.renew-interval-ms` default 10000, lease `workflow.shard.lease-ms` default 30000) extends `leased_until` from the engine `Clock` and does not increment `epoch`. A failed renew drops that shard immediately. `leased_until` is the engine clock, not PostgreSQL `now()`.

**Follow-up.** What does graceful shutdown do that a crash does not? Shutdown clears the owner and increments the epoch before the method returns, so another process can acquire at once. Process death leaves the row until `leased_until`. Tests move the `Clock` rather than sleeping for expiry.

### 1.38 The owner loses the lease in the middle of an append. What hits the database?

*Difficulty: hard* · *Type: scenario*

**Answer.** `ShardOwnership.fence` runs inside the append transaction, before the instance is dirtied. It locks `shard_lease` with `PESSIMISTIC_WRITE` and appends only when `owner_id` and `epoch` still match the epoch this process acquired and `leased_until` is still ahead of the engine clock. A mismatch drops the local epoch and throws `ShardNotOwnedException`, which rolls the transaction back. The stale owner writes zero events, mints no task token, and leaves no visibility task. The caller that does not hold the shard acknowledges the Kafka record and does not append. `GET`, a query, and an idempotent `POST` of an existing key do not fence.

### 1.39 Why does Compose still run one engine replica?

*Difficulty: medium* · *Type: trade-off*

**Answer.** Phase 21 is implemented and tested with two engine contexts against one Postgres. Each shard has one owner. A second process may append, and may index visibility, only for shards it currently leases. `docker-compose.yml` still runs one engine replica. Phase 22 documents more than one replica and does not turn that on. Setting `replicas` above 1 there is forbidden. Phase 9 (claim current-state rows with `SKIP LOCKED`) is not planned. Phase 21 replaced it: since Phase 14 the worker decides from history, and the shard owner is the only process that appends that history.

**Follow-up.** How do two engines avoid a split brain on Kafka? Each process uses its own consumer group. The group id contains `workflow.shard.owner-id` (`workflow-engine-<owner>`, `workflow-engine-workflow-tasks-<owner>`, `workflow-engine-query-results-<owner>`, `workflow-engine-heartbeats-<owner>`), with `auto-offset-reset: earliest`. A server acknowledges results for other shards without appending. Heartbeats use that same per-owner group.

## Phase history

### 1.40 What did Phases 1 through 7 establish, and why is that not the finished product?

*Difficulty: easy* · *Type: concept*

**Answer.** Phase 1 was one process, PostgreSQL, a linear `ORDER` saga, in-process stubs, and REST start/get. It did not auto-resume. Phase 2 added a scanner that re-invoked a committed `RUNNING` step and incremented `attempt` (`V2` `next_attempt_at`). Phase 3 added `deadline_at` (`V3`) and `TimeoutPoller`. Phase 5 moved activities to one worker over Kafka. Phase 6 stored finished attempts in the worker database. Phase 7 added compensation statuses (`V4`: instance `COMPENSATING` / `COMPENSATED`, forward-step `COMPENSATED`). That is the current-state core. Since Phase 14 the executor appends history and the worker decides. Do not describe Phase 7 as the finished clone. The live rules are the current contract in `docs/architecture.md`.

### 1.41 Which phases were skipped, withdrawn, or left unbuilt, and what stands in their place?

*Difficulty: hard* · *Type: concept*

**Answer.** Phase 4 (harden the worker port) was skipped because `Activity` already lived in `engine-api` and the package test already kept stubs out of the executor. Phases 8 and 9 are not planned. Phase 15 task queues replace a worker split, and Phase 21 replaces current-state multi-instance. Phases 10 and 12 are withdrawn: signals and timers as updates to `workflow_step`, and gRPC-if-Kafka-is-slow, were discarded once replay shipped. Phase 11 (metrics and traces beyond health and structured logs) is still planned. There is no clone phase after 23. Flyway's highest engine migration is `V15__cancel_heartbeat_retry.sql`. There is no `V8` and no `V10`. The worker chain stops at version 3.

**Follow-up.** What did Phase 13 append that Phase 14 threw away? Phase 13 wrote step-level events (step start, step complete, compensation planned, and similar) whose names are not in `HistoryEventType`. The scanner still decided from the projection. Phase 14 replaced those types with workflow-task events and made history the source of truth. An open execution admitted by Phase 13 code, with no `WORKFLOW_TASK_SCHEDULED`, is skipped by `RecoveryScanner` with a warning.

### 1.42 What did Phase 14 change about who chooses the next activity?

*Difficulty: medium* · *Type: concept*

**Answer.** Before Phase 14, `WorkflowExecutor` read `workflow_instance` and `workflow_step` and published the next activity. `OrderWorkflowDefinition` was the interpreter. Phase 14 moved the decision to the worker. The definition is now the projection layout: five forward names (`CREATE_ORDER`, `RESERVE_INVENTORY`, `PROCESS_PAYMENT`, `CREATE_SHIPMENT`, `SEND_NOTIFICATION`) and the `COMPENSATE_*` name of each, `definition_version` 1, queues `order-workflows` and `order-activities`. Compensation is a try/catch in `OrderWorkflowImpl`. `ACTIVITY_FAILED` leaves the instance status alone. A compensation row is inserted when that activity is scheduled, and the instance becomes `COMPENSATING` in that schedule. `WORKFLOW_FAILED` sets `COMPENSATED` only when at least one compensation row exists and every compensation row is `COMPLETED`. Otherwise it sets `FAILED`.

### 1.43 Why are the terminal `@Version` counts 11, 3, and 11?

*Difficulty: hard* · *Type: internals*

**Answer.** JPA `@Version` on `workflow_instance.version` rises by exactly one per append transaction, because each append dirties `last_event_id`. The admit insert stays at 0. Happy path: for each of five activities, one completion schedules it and one result schedules the next workflow task (10), then the closing completion appends `WORKFLOW_COMPLETED` (11). `failAt=CREATE_ORDER` schedules the activity (1), records `ACTIVITY_FAILED` and a workflow task (2), and `WORKFLOW_FAILED` with nothing to compensate (3), status `FAILED`. `failAt=PROCESS_PAYMENT` runs two successes, one failure, and two compensations (`COMPENSATE_RESERVE_INVENTORY`, then `COMPENSATE_CREATE_ORDER`), each a schedule plus a result, then the failing close: 11, status `COMPENSATED`. The first completion also moves `PENDING` to `RUNNING`. There is no separate instance-only `RUNNING` transaction. Through Phase 13 the terminals were 10, 2, and 6. The visibility insert in `beforeCommit` must not add another increment. Its id is client-generated.

**Follow-up.** Why did Phase 14 add one? The first workflow-task completion is its own transaction and folds `PENDING` → `RUNNING` into the schedule of the first activity. `ORDER` still schedules that activity in the same transaction, so the extra transaction is the one that used to be missing, and the terminals moved from 10 / 2 / 6 to 11 / 3 / 11. A timer-only or signal-only run is `RUNNING` at version 1 because that first completion schedules no activity and still moves the status.

### 1.44 What did Phases 15 through 19 add without moving those version counts?

*Difficulty: easy* · *Type: concept*

**Answer.** Phase 15 added task queues, random task tokens, and sticky workflow tasks. History was unchanged, so the counts stayed. Phase 16 runs the saga as `OrderWorkflowImpl` on the sticky path. Phase 17 added timers, signals, and queries (`V9`). Phase 18 added version markers with no schema change. The marker shares the workflow-task completion that first records it. Phase 19 added child workflows and continue-as-new (`V11__child_and_continue_as_new.sql`: `parent_workflow_id`, `lineage_id`, `continued_from_workflow_id`, `continued_workflow_id`, and `CONTINUED_AS_NEW`). `ORDER` does not call `getVersion`, `executeChild`, or `continueAsNew`, and it sends no retry policy, so its terminals stay 11 / 3 / 11. Probe types `PARENT_CHILD`, `CHILD_ECHO`, `CONTINUE_RUN`, `SIGNAL_CONTINUE`, `TIMER_CONTINUE`, and `HOLD_CONTINUE` exist only on the `test` profile and use `order-workflows`. `TIMER_SIGNAL` is registered only when `spring.profiles.active` includes `test`.

### 1.45 What did Phases 20 through 23 add, and what did they refuse to change?

*Difficulty: medium* · *Type: concept*

**Answer.** Phase 20 added `visibility_task` and `workflow_visibility` (`V12`) and, after Phase 21, `shard_id` on the task (`V13`). Indexing follows the shard owner and does not change `@Version`. Phase 21 added `shard_lease` and `ShardOwnership.fence`. Phase 22 added bearer auth, Caddy TLS, and DML-only roles (`V14` revokes the runtime role on `flyway_schema_history`). Phase 23 added cancel, terminate, heartbeats, and per-activity retry (`V15__cancel_heartbeat_retry.sql`), including `cancel_requested`, `heartbeat_deadline_at`, and `activity_retry`. `V15` keeps `CONTINUED_AS_NEW` in the status checks and adds `CANCELED` and `TERMINATED`. `ORDER` still sends no retry policy and no heartbeat timeout. The first workflow-task completion still moves `PENDING` to `RUNNING`. The counts stay 11 / 3 / 11.

**Follow-up.** Which clocks does an interviewer usually mix up? Activity start-to-close (on the command, `ORDER` 5 minutes, stored on `deadline_at`), heartbeat timeout (optional, `ORDER` sends null), the worker's wait for a heartbeat reply (5000 ms, not the engine deadline), workflow-task timeout (10000 ms), sticky schedule-to-start (5000 ms, appends nothing), activity republish spacing (`workflow.dispatch.republish-after-ms` 30000), durable timer fire (`TimerPoller`), and query HTTP wait (3000 ms, `504`). `started_at` and `completed_at` use PostgreSQL `now()`. Deadlines use the engine `Clock`.

### 1.46 What does a missing or unknown bearer token do, including on an oversized body?

*Difficulty: easy* · *Type: scenario*

**Answer.** `ApiKeyAuthFilter` matches `/api/v1` and `/api/v1/**` at the highest precedence. Tokens come from `workflow.auth.api-keys` (`WORKFLOW_AUTH_API_KEYS`). There is no default. Empty configuration refuses startup. A missing, malformed, or unknown token is `401` with body `{"error":"Unauthorized"}` and `WWW-Authenticate: Bearer`. The credential is not logged. `BodySizeFilter` runs after auth and caps POST, PUT, and PATCH under `/api/` at 65536 bytes (`413`). An anonymous oversized body is `401`, because auth runs first. `/actuator/health` is open. Actuator exposes `health` only. Phase 22 keys are full access, so no production path returns `403` today. `writeDenial` can emit `{"error":"Forbidden"}` for a later check. The local demo token `local-demo-key` is local-only.

### 1.47 What is the crash contract an interviewer should be able to recite?

*Difficulty: hard* · *Type: scenario*

**Answer.** Terminal `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are not retried. After `WORKFLOW_TERMINATED` commits, nothing else is appended. An outstanding workflow task is republished by the owner on the queue the matching row names, same attempt and token. Past `workflow_task_deadline_at`, `TimeoutPoller` appends `WORKFLOW_TASK_TIMED_OUT` and a retry. A `RUNNING` step whose `activity_retry` is `IN_FLIGHT` and whose `deadline_at` is still in the future is republished at the same attempt. A due `WAITING` row is promoted by the owner with a new token and no event. A due deadline with retries left schedules `WAITING` and appends nothing. A due deadline with the policy exhausted appends `ACTIVITY_TIMED_OUT`. A due `heartbeat_deadline_at` uses error `HEARTBEAT_TIMEOUT`. When both deadlines are due, the error is `HEARTBEAT_TIMEOUT`. The full table is the crash contract in `docs/architecture.md` and [failure and recovery](../final-architecture/07-failure-and-recovery.md).

**Follow-up.** What did Phase 1 do with a crash mid-step? It left a readable `RUNNING` row and did not resume. Phase 2 re-invoked and incremented `attempt`. Phase 14 replaced re-invoke with republish-from-history. Idempotent `200` still must not submit the executor. The scanner does.

### 1.48 Why is the engine `Clock` movable in tests, and what must tests not assert?

*Difficulty: medium* · *Type: internals*

**Answer.** Deadlines, lease expiry, timer fire, sticky schedule-to-start, and retry backoff are engine-clock instants. Tests move that `Clock` (`AdjustableClock`). They do not `Thread.sleep` for a deadline, and they do not assert equality between a JVM `Instant.now()` and a PostgreSQL `TIMESTAMPTZ`. `fire_at` on `workflow_event` and `workflow_timer` is the engine clock. `created_at`, `started_at`, and `completed_at` are database time. `201` tests must pin the admit snapshot: `PENDING`, `version` 0, `currentStep` null, all steps `PENDING`, proved with a blocked first stub while POST returns. Happy path asserts five `COMPLETED` steps in position order, `attempt` 1, `version` 11, `currentStep` `SEND_NOTIFICATION`.
