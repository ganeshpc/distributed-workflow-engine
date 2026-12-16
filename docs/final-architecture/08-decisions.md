# 8. Decisions

Each entry is a decision the code already made. Context is the problem. The decision is what the classes do. Alternatives are what was refused or deferred. Trade-offs are the costs you accept. The Temporal line says what the production system does and why this repository differs. Revisit says what would make the decision wrong.

The failure behavior those decisions produce is in [07-failure-and-recovery.md](07-failure-and-recovery.md). Tables and columns are in [03-data-model.md](03-data-model.md). Routes and topics are in [06-transport-and-api.md](06-transport-and-api.md). Interview answers that use these decisions are in [09-interview-qa.md](09-interview-qa.md).

Early sections of `docs/architecture.md` still describe Phase 1 (in-process activities, terminal `@Version` 10, a scanner that increments `attempt`). The entries below follow the code through Phase 23. `docs/production.md` is the design for what was deliberately not built. Where that page says "not implemented," there is no class that does the work.

## 1. PostgreSQL is the source of truth

**Context.** After a process dies, someone has to answer "what has this execution done?" from disk. A broker log can be compacted, reassigned, or read by a consumer that is behind.

**Decision.** Orchestration state lives in PostgreSQL 16. Since Phase 14, `workflow_event` is the record. `WorkflowHistory.append` persists one new row. `prepare` assigns `event_id`, applies the projection, and returns an unsaved row. `persist` saves rows that `prepare` built. Neither updates an existing event. `WorkflowEventRepository` only loads by `workflow_instance_id` ordered by `event_id`. Migrations add columns. They do not `UPDATE` or `DELETE` `workflow_event`. Deletes that do exist are other tables: `workflow_timer`, `task_attempt`, `activity_retry`, `visibility_task`, and `workflow_sticky`.

**Alternatives.** Kafka as the workflow store. Rebuild instance state by consuming task topics. A second history log beside the projection.

**Trade-offs.** Postgres is the scaling ceiling and the backup. A leaked `workflow_runtime` password can still `UPDATE` or `DELETE` history: `engine/src/main/resources/db/engine-privileges.sql` grants `SELECT, INSERT, UPDATE, DELETE` on tables the migrator creates. Append-only is a code rule, not a privilege revoke. `V14__runtime_role_flyway_history.sql` revokes that role on `flyway_schema_history` only.

**Temporal.** The history service stores immutable events per shard in its persistence (Cassandra or Postgres, depending on deployment). Matching and frontend are not the record.

**Revisit.** When history volume needs archival. The sweeper in `docs/production.md` is not in the code. Do not start by making Kafka the record.

## 2. Event-sourced history plus a projection

**Context.** Replay needs an ordered log. `GET /api/v1/workflows/{id}` needs one row a client can poll. Doing both from a scan of events on every GET couples the read path to history length.

**Decision.** `WorkflowHistory.append` assigns `event_id` from `last_event_id + 1`, calls `WorkflowProjection.apply`, and persists the event, in the caller's transaction. `workflow_instance` and `workflow_step` are that projection. `GetWorkflowService` reads the instance. It does not read `workflow_visibility`. Nothing that decides reads the projection to choose the next command. The worker receives history events.

`MARKER_RECORDED`, `TIMER_STARTED`, `TIMER_FIRED`, `WORKFLOW_SIGNALED`, and the child start and close events do not by themselves rewrite a step row. `WORKFLOW_TERMINATED` sets status `TERMINATED` and marks `RUNNING` steps `FAILED` with error `TERMINATED` (`WorkflowProjection`).

**Alternatives.** Store only current state (Phases 1–7 did this). Store only events and fold them on every read. Let the executor decide the next step from `workflow_step.status` (the pre-Phase-14 machine).

**Trade-offs.** Two representations can disagree. `RecoveryScanner` logs `reason=history_row_mismatch` and skips when the outstanding workflow task in history is not `workflow_task_scheduled_event_id`. The projection is updated in the same transaction as the event, so a commit cannot leave one without the other. A bug in `WorkflowProjection.apply` can still make the columns tell a story the events do not.

**Temporal.** Clients do not read the mutable shard row. They read history or the visibility store. This project keeps the mutable row because the Phase 1 API was a snapshot, and Phase 14 kept that GET.

**Revisit.** If GET must be correct under a projection bug, read history and fold it. That is a latency change, not a new source of truth.

## 3. Kafka is the carrier, not the store

**Context.** Workers are another process. The engine has to hand them tasks and take results back. The handoff must not become the record of what the workflow decided.

**Decision.** `KafkaTaskPublisher` commits first, then `kafka.send`, then waits up to 10 seconds for the ack. Producer `acks` is `all` in both `engine/src/main/resources/application.yml` and `worker/src/main/resources/application.yml`. Records for tasks are keyed by workflow id. Heartbeat replies are keyed by the activity task token, and that key is not logged.

Topics, from `workflow.dispatch` in both YAML files:

| Name | Role |
|---|---|
| `workflow.tasks.` + queue | Workflow tasks. `ORDER` uses `order-workflows`. A sticky task uses the worker queue, default `sticky-worker-1` |
| `activity.tasks.` + queue | Activity tasks. `ORDER` uses `order-activities` |
| `workflow.task.results` | Worker decisions |
| `activity.results` | Activity completions |
| `workflow.queries.` + queue | Query tasks, full history |
| `workflow.query.results` | Query replies |
| `activity.heartbeats` | Heartbeats, keyed by task token |
| `activity.heartbeat.results` | Heartbeat replies |

`ShardOwnerEnvironmentPostProcessor` pins one owner id per process and sets `spring.kafka.consumer.group-id` to `workflow-engine-<owner>`, the workflow-task result group to `workflow-engine-workflow-tasks-<owner>`, and the heartbeat group to `workflow-engine-heartbeats-<owner>`. `workflow.dispatch.query-results-group` in YAML is `workflow-engine-query-results-${workflow.shard.owner-id}`, so it uses that same id. Every engine therefore receives every result. Only the lease holder appends. Worker groups do not contain an owner id: `workflow-worker-tasks`, `workflow-worker-workflow-tasks`, `workflow-worker-queries`, `workflow-worker-heartbeats`.

**Alternatives.** gRPC long-poll (Phase 12, withdrawn). An outbox table plus a relay. Kafka transactions spanning the database. One shared consumer group so only one engine sees each result.

**Trade-offs.** Direct publish can lose a message between commit and ack. `RecoveryScanner` republishes from Postgres. A shared consumer group would hide results from the owner that does not happen to be assigned the partition. Per-owner groups duplicate the read and make the lease the filter. That costs broker read amplification and keeps ownership out of the partition map.

**Temporal.** Frontend, history, matching, and workers talk RPC. Task queues are a matching service, not a Kafka topic per queue. This project uses one topic per queue name because Phase 5 already had Kafka and Phase 15 added the queue suffix (`TaskQueueNames.topic`).

**Revisit.** When a lost publish that the scanner repairs in `workflow.recovery.interval-ms` (default 2000) is too slow, or when the broker must authenticate. SASL is design-only (`docs/production.md`, "Kafka authentication"). Do not add a second publish path beside the scanner until a lost message is one the scanner cannot see. The scanner sees outstanding rows. It does not see a result that was published by the worker, acknowledged, and then dropped by the engine error handler after retries. That result comes back only if the activity is republished and the worker's `activity_completion` row is still there. See [07-failure-and-recovery.md](07-failure-and-recovery.md).

## 4. No XA, and what stands in for an outbox

**Context.** A workflow step calls a payment system that will not join a Postgres transaction. Two local databases (engine and worker) plus a broker cannot be one atomic commit without a coordinator that fails independently.

**Decision.** No XA, no `JtaTransactionManager`, no chained transaction manager. Search the Java sources and you will not find them. The saga is the consistency model: forward activities, then compensation inside `OrderWorkflowImpl`.

Substitutes, each local:

- Commit the history transaction, then publish. `RecoveryScanner` is the relay.
- `VisibilityTaskWriter` inserts `visibility_task` in `beforeCommit` of the append transaction, with a client-generated UUID. A rejected `fence` rolls that insert back. The insert does not dirty `workflow_instance`, so `@Version` rises once.
- `ActivityIdempotencyStore` commits `activity_completion` in the worker database, then `TaskListener` publishes. The worker datasource URL is `jdbc:postgresql://localhost:5433/worker`. The engine URL is `jdbc:postgresql://localhost:5432/workflow`. Compose maps host `5433` to `worker-postgres:5432` and does not point both processes at one database.
- `LinkedExecutions` admits a child or a continued run in the parent's Postgres transaction. One database, one commit. Not a distributed transaction.

**Alternatives.** XA / two-phase commit across payment, inventory, and the engine. A transactional outbox for Kafka. A transfer-task outbox that admits the child on the shard of the child's own id.

**Trade-offs.** There is a window after commit and before publish. There is a window after the activity runs and before `activity_completion` commits. Both are at-least-once and are closed by idempotency, not by a coordinator. A true outbox would remove the publish window and add a relay to operate. The architecture doc still draws that relay as planned. It is not in the schema.

**Temporal.** Activities are at-least-once. The server records the result once. There is no XA with the user's database. Child workflows cross shards via transfer tasks. This project refuses that transfer so the parent event and the child row commit together. See entry 15.

**Revisit.** Add a Kafka outbox only for a message the scanner cannot reconstruct from history and `task_attempt`. Do not add XA.

## 5. One transaction per transition

**Context.** One `@Transactional` around admit and every activity rolls back `RUNNING` when the process dies mid-step, so a second connection never sees the step that was in flight. That was the Phase 1 failure this repository refused.

**Decision.** `StartWorkflowService`, `WorkflowExecutor`, and the pollers do not put `@Transactional` on the method that both writes and publishes. `WorkflowExecutor` holds a `TransactionTemplate`. Each of these is its own transaction: admit (`insert`), workflow-task completion (`applyWorkflowTaskCompletion`), activity result (`applyActivityResult`), timeout (`applyTimeouts`), signal (`applySignal`), cancel (`applyCancel`), terminate (`applyTerminate`), timer fire (`applyTimerFired`), heartbeat (`applyHeartbeat`), and promote (`promoteDue`). `afterCommit` publishes after `tx.execute` returns. It is not a Spring `TransactionSynchronization`. The only synchronization is `VisibilityTaskWriter`'s `beforeCommit`.

`CommandMatcher.match` is pure and runs inside the workflow-task transaction. `RecoveryScanner.scan` and `TimeoutPoller.scan` and `TimerPoller.scan` do not open a transaction. They call the executor, and each due execution is one transaction there.

Several events may be inserted in one of those transactions. A matched workflow task appends `WORKFLOW_TASK_COMPLETED` and every new command before commit. `@Version` rises once per transaction, not once per event (`WorkflowExecutor.committedVersion`).

**Alternatives.** One transaction for the whole saga. One transaction per event, which would make `@Version` count events and would let a crash split "task completed" from "activity scheduled." A separate transaction that only flips `PENDING` to `RUNNING` before the first activity. Phase 14 folds that flip into the first workflow-task completion. `TimerSignalQueryTest.firstWorkflowTaskWithoutAnActivityMarksTheInstanceRunning` shows a timer-only run at version 1 with status `RUNNING`.

**Trade-offs.** A crash between transactions leaves a legal intermediate state: instance `RUNNING` with an outstanding workflow task, or a step `RUNNING` while the activity is in flight. Scanners exist because those states are durable on purpose. Callers must not wrap `WorkflowExecutor.run` in their own transaction. `run` publishes.

**Temporal.** Each history mutation is one shard transaction. A workflow task's commands are applied as one batch. Same shape.

**Revisit.** If a single completion must not hold the row lock across child admission, split the child insert. That reopens the "parent event committed, child missing" crash, which entry 15 refuses.

## 6. Optimistic `@Version` and a pessimistic instance lock

**Context.** Two writers (a result listener and a timeout poller) can touch one execution. A lost update would fork history. A version column without a lock still serializes commits, but the loser retries the whole decision against a new snapshot. A lock without a version hides lost updates from readers who expect the column to count transactions.

**Decision.** `WorkflowInstanceEntity.version` is the only JPA `@Version`. Do not write `version = version + 1` in SQL. Every append dirties `last_event_id`, so the version rises by one. Heartbeats, sticky routing, and `activity_retry` updates do not append and do not bump it (`TaskAttempts` and `ActivityRetries` say so).

The lock is `LockModeType.PESSIMISTIC_WRITE` after the shard fence. `lockOpen` and `lockForDecision` in `WorkflowExecutor`. There is no `@Lock` on `WorkflowInstanceRepository`. `lockForDecision` locks the smaller UUID first when the execution has a parent.

**Alternatives.** Optimistic only: catch `ObjectOptimisticLockingFailureException` and retry. Pessimistic only: drop `@Version`. `SKIP LOCKED` queues of current-state rows (Phase 9, not planned).

**Trade-offs.** The lock is held for the append, including a child insert. That is the right critical section and a bad place to do I/O to Kafka. Publish stays outside. `@Version` is what tests assert (11, 3, and 11) and what a client sees on GET. It is not the fencing token. `shard_lease.epoch` is.

**Temporal.** The shard lock is pessimistic. `rangeId` is the fence. A row version on the mutable execution info exists inside the shard, but clients are not taught to treat it as the correctness boundary. This API exposes `version` because the projection is the GET body.

**Revisit.** If lock wait becomes the latency, shorten the transaction. Do not drop the fence to shorten it.

## 7. Positional command matching

**Context.** The worker replays from the first event and returns every command. The engine must accept the new suffix and reject a workflow that does not reproduce the prefix. Accepting the whole list again would duplicate activities.

**Decision.** `CommandMatcher.match` lines command events up by position. Command events are `ACTIVITY_SCHEDULED`, `TIMER_STARTED`, `MARKER_RECORDED`, `WORKFLOW_COMPLETED`, `WORKFLOW_FAILED`, `WORKFLOW_CANCELED`, `CHILD_WORKFLOW_STARTED`, and `WORKFLOW_CONTINUED_AS_NEW`. Compared fields: activity name; timer id and `timeoutMillis`; marker change id (`step_name` / `activityName`) and version (`attempt`); child workflow type and child id. Not compared: `fire_at`, heartbeat timeout, retry policy, input JSON, activity start-to-close timeout.

`NON_DETERMINISTIC` means a command disagrees, the list is shorter than history, or a command in the recorded prefix is null (`actual == null` in the first loop of `CommandMatcher.match`). `BAD_COMMAND` means a null command in the extension, a command after a closing command, a duplicate activity name, a duplicate timer id, or a duplicate explicit child id. `LinkedExecutions.rejectReason` also fails the task with `BAD_COMMAND` for an unknown child type, a child id that is not a UUID or already exists, or input that is not JSON. `completion.failure()` that starts with `UNSUPPORTED_VERSION` is recorded as that cause. Any other worker failure string is `WORKER_FAILURE`. `failWorkflowTask` appends `WORKFLOW_TASK_FAILED` and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, and nothing for the commands. The execution stays open.

**Alternatives.** Match by activity name only, ignoring order. Trust the worker and append whatever it sends. Hash the whole command list and compare one digest.

**Trade-offs.** Name-only matching cannot see a swapped step. A digest cannot say which command moved. Position matching can, and it forces the SDK to be deterministic. A legal change to workflow code that inserts a command in the middle fails closed executions' replays unless a version marker occupies that position (entry 14). JSONB whitespace is why input is not compared.

**Temporal.** The server compares the generated commands to the commands already in history (command events versus the replay). A mismatch fails the workflow task. Same idea. Temporal's matcher is inside the history service. Here it is `CommandMatcher`, a pure function with no I/O.

**Revisit.** When an activity must be scheduled twice under the same name. Today a second `SCHEDULE_ACTIVITY` for a name is `BAD_COMMAND`, because the name is the projection row (`UNIQUE (workflow_instance_id, name)` on `workflow_step`).

## 8. Deterministic SDK on a thread pool, not a parked thread

**Context.** Workflow code has to survive the worker process. The obvious implementation keeps the thread blocked on `executeActivity` until the result arrives. That thread dies with the process, and so does the call stack.

**Decision.** `WorkflowRuntime.decide` runs the workflow class on a `workflow-sdk-` thread from a pool of `ReplayDriver.MAX_WORKFLOW_THREADS` (8). The function starts at the first event of the list it is given. A recorded result resumes the call. The first command that history does not contain yet stops the function. `decide` blocks the caller until the command list is complete, then returns the thread to the pool. `StickyHistoryCache` stores events, keyed by run id. It does not store a thread. `Workflow`'s contract says `System.currentTimeMillis`, `Instant.now`, `Random`, `UUID.randomUUID`, and external calls are non-deterministic on that thread. Nothing in the SDK blocks those calls. `CommandMatcher` rejects a command list that does not reproduce history. `WorkflowReplayer` throws `NonDeterministicWorkflowException` when a recorded JSON history does not reproduce. The live worker does not throw that exception. `ReplayDriver` uses `System.nanoTime` on the caller thread only, with `REPLAY_DEADLINE_MS` of 60000, to bound `decide`. That clock is not `Workflow.sleep`. `Workflow.DEFAULT_VERSION` is `-1`.

**Alternatives.** Block a platform thread per open workflow (one thread per execution). Persist the JVM stack. Re-run only the new code and cache local variables.

**Trade-offs.** Every wake-up re-executes from event 1. CPU grows with history length. Continue-as-new (entry 15) is how a long run stays short. The pool of 8 means a ninth concurrent decision waits. That is a worker limit, not an engine limit. A call that changes the command list fails the match and leaves the execution open. A call that does not change commands is invisible. There is no sandbox. History is not corrupted either way: the mismatch path appends `WORKFLOW_TASK_FAILED` and a retry, not the bad commands.

**Temporal.** The Java SDK is the same model: workflow threads are cooperative and replayed, not OS threads pinned for the life of the execution. Sticky execution caches the state so replay can be partial. This worker caches the event list and still calls the function from the start of that list. It does not cache interpreter state.

**Revisit.** If replay CPU dominates, cache the replayed state the way the Temporal SDK's workflow thread does, and invalidate it on a cache miss. Do not do that by pinning OS threads.

## 9. Sticky workers

**Context.** Replaying a long history on every signal is wasted work when the same worker just ran that execution.

**Decision.** The worker sets `workflow.worker.sticky-queue` (default `sticky-worker-1`) and `consume-sticky: true`. After a completion it can name that queue. `TaskAttempts.assignSticky` stores `workflow_sticky`. The next publish goes there with only the new events (`partialHistory`). The engine's schedule-to-start budget is `workflow.matching.sticky-schedule-to-start-ms` (default 5000), copied onto the row. It is not taken from the worker. A due deadline or `WorkflowTaskCompletion.cacheMiss()` calls `forceNormal`: same attempt, same token, normal queue, full history, no new event. The cache is an LRU of `workflow.worker.sticky-cache-size` (default 1000) histories.

**Alternatives.** Always send full history. Pin the execution to a worker with no timeout. Keep the parked thread and call that stickiness.

**Trade-offs.** A dead sticky worker stalls the execution for up to 5 seconds of engine clock, then the normal queue takes it. A cache that is too small causes misses and full replays, which is correct and slower. Stickiness is per run id. Continue-as-new does not copy it, so a new run cannot replay another run's prefix by accident.

**Temporal.** Sticky queues and a schedule-to-start timeout are the same feature. Temporal's matching service releases the sticky task back to the normal queue. Here `TaskAttempts.routeOutstanding` does it inside the fenced publish transaction.

**Revisit.** When many workers each want a sticky queue, the topic-per-queue model creates many topics. A matching service with long-poll would avoid that. Phase 12's gRPC poll was withdrawn. Do not add it beside Kafka.

## 10. Task tokens live in Postgres

**Context.** A completion can arrive twice, late, or forged. The workflow id plus the attempt is not enough once a retry has minted a new attempt and the old worker is still running.

**Decision.** `TaskAttempts` stores `UUID.randomUUID()` as `task_attempt.token` (`VARCHAR(64)` primary key, `V7__task_queues.sql`). Unique key `(workflow_instance_id, kind, scheduled_event_id, attempt)`. `kind` is `WORKFLOW` or `ACTIVITY` (`TaskKind`). `routing` is `PENDING`, `STICKY`, or `NORMAL` (`TaskRouting`). The token is minted in the scheduling transaction (`mintWorkflow`, `mintActivity`) and consumed in the completion transaction (`consume`, `consumeActivity`, `consumeAll` on terminate). A completion whose token is missing, longer than 64 characters, the wrong kind, or the wrong attempt appends nothing. INFO logs say a token was minted. They do not print it.

**Alternatives.** A signed JWT as the token, so the engine need not store it. Kafka message id as the idempotency key. Trust the worker.

**Trade-offs.** The token table is matching state that must be failed over with the shard. It is in the engine database, so the lease holder sees it. A JWT would avoid the row and would still need a revocation list once a timeout invalidates an attempt. The row is the revocation list. The runtime role can delete tokens. That is the same privilege note as entry 1.

**Temporal.** Task tokens are opaque bytes minted by matching (or by history, depending on the task). A completion with a stale token is dropped. Same rule. Temporal does not ask the user to treat the token as a secret in logs. This code forbids INFO logs of it because the token is the capability to complete the attempt.

**Revisit.** If `task_attempt` becomes large, delete consumed tokens is already what `consume` does. The live set is outstanding attempts only.

## 11. A separate activity-idempotency database

**Context.** The activity may commit a business effect and then lose the process before the engine hears about it. The engine cannot be the idempotency store for that window, because the engine has not been told the attempt finished. Putting the store in the engine database would also make the worker depend on engine tables.

**Decision.** The worker has its own Postgres. Flyway location `classpath:db/worker`. `activity_completion` primary key `(workflow_id, step_name, attempt)` (`V1__activity_completion.sql`). `V2` adds nullable `task_token VARCHAR(64)`. `V3` adds `error_type TEXT`. `ActivityIdempotencyStore.record` commits after `execute` and before publish. `find` short-circuits a redelivery. Roles are `worker_migrator` and `worker_runtime`, created by `docker/postgres/init-worker-roles.sh`. There is no worker migration that revokes `worker_runtime` on `flyway_schema_history`. The engine chain does that for `workflow_runtime` in `V14`. `WorkerRuntimeRolePrivilegeTest` asserts the worker schema version is 3.

**Alternatives.** Idempotency inside the stub, left to the author. One database for engine and worker. Store the result only in Kafka (compacted topic).

**Trade-offs.** Two databases means two backups and no atomic "result stored and history appended." That gap is intentional. The worker can prove it finished. The engine can prove it recorded the finish. Neither waits on the other's transaction. A stub that is not idempotent still runs twice if it dies before `record`. The table does not make payment APIs idempotent. It makes the worker's publish idempotent.

**Temporal.** The SDK's activity can take an idempotency token, and users are told to make activities idempotent. The server does not keep the activity's business result as a substitute for that. This worker does keep the completion payload so a redelivery does not call `execute` again. That is stronger than Temporal's default for the worker process, and it is still not exactly-once side effects.

**Revisit.** If activities become real services with their own databases, this table stays the worker's memory of "I already published this attempt." The business idempotency key belongs in the activity, often the workflow id plus the activity name plus the attempt.

## 12. Timers are a table and a poller

**Context.** `Thread.sleep` in workflow code dies with the process and is non-deterministic. A timer has to fire once, on the engine clock, after a restart.

**Decision.** `Workflow.sleep` records `START_TIMER`. `WorkflowExecutor.appendTimer` sets `fire_at` to `clock.instant().plusMillis(durationMillis)` and inserts `workflow_timer` (`V9__timers.sql`, primary key `(workflow_instance_id, started_event_id)`, columns `timer_id` and `fire_at`). `TimerPoller` selects rows with `fire_at` at or before the engine clock, batch `workflow.timer.batch-size` (default 100), interval `workflow.timer.interval-ms` (default 1000). It calls `fireTimer` only when `ownsOrPrefers` the stored shard. The fire transaction appends `TIMER_FIRED` and deletes the row. A closed run deletes the row and appends nothing. Continue-as-new deletes pending timers and does not copy them (`LinkedExecutions.continueAsNew`). `TimeoutPoller` is a different clock: activity and workflow-task deadlines, not `workflow_timer`.

**Alternatives.** A timer wheel in memory. `pg_cron`. Kafka delayed messages. One poller that also does timeouts (the code keeps them separate so a durable timer is not confused with a start-to-close deadline).

**Trade-offs.** Fire granularity is the poll interval, not the millisecond on `fire_at`. A timer due just after a pass waits until the next pass. A single `schedule-` thread runs recovery, timeout, and timer scans, so a long pass delays the others. Batch size 100 caps one pass. A hot shard with thousands of due timers catches up over passes. The worker cannot pick `fire_at`. Command matching ignores it, so a replay does not fight the engine clock.

**Temporal.** Timers are tasks in the history shard's timer queue, fired by the shard owner. Same ownership rule. Temporal does not ask the worker for the fire time either.

**Revisit.** When timer volume makes a 1-second poll and a batch of 100 too coarse, add an index-ordered claim (`idx_workflow_timer_fire_at` already exists) and more than one timer thread. Do not move timers onto Kafka.

## 13. Queries replay on a worker, over Kafka

**Context.** A query is a read of workflow state that may exist only in local variables, not in the projection. It must not append and must not block a workflow task on the instance lock.

**Decision.** `POST /api/v1/workflows/{id}/queries/{name}` calls `QueryWorkflowService.query`. It loads the instance, reads full history (`WorkflowHistory.readApi`), publishes a `QueryTask` on `workflow.queries.<taskQueue>`, and waits in `QueryDispatcher.ask` for `workflow.query.timeout-ms` (default 3000). No answer is `QueryTimeoutException`, HTTP 504 body `Gateway Timeout`. A publish failure or interrupt is `QueryUnavailableException`, HTTP 503 body `Service Unavailable`. An unknown query name comes back as a failure starting with `UNKNOWN_QUERY` and becomes HTTP 404. A handler that calls `Workflow` fails the query with `QUERY_MUTATION` inside `ReplaySession`. `QueryWorkflowService` turns that into `IllegalStateException("query failed")`, and `RestExceptionHandler` maps it to HTTP 500 body `Internal Server Error`. The call does not fence a shard and does not append. Any engine may serve it. The reply consumer group contains the owner id, so the process that is waiting is the one that completes the in-memory future. Other engines ignore a reply they did not ask for.

**Alternatives.** Compute the query inside the engine by interpreting history (the engine must not depend on `workflow-sdk`; `WorkflowExecutorPackageTest` checks that). Store queryable fields on the projection only. Hold the instance lock and run the query on the history host.

**Trade-offs.** A query needs a worker on that task queue. No worker means 504. The result can be stale relative to a signal that commits while the query is in flight, because the query copied history before the wait. It does not change history, so the staleness is a read skew, not a fork. Query handlers that touch `Workflow` are a 500, not a recorded event.

**Temporal.** Queries are dispatched to a worker that replays, often the sticky one, and the frontend waits. A query is not a history event. Consistent query (wait for the sticky worker to finish its current task) is a later refinement this code does not implement. This query always sends the full history it just read.

**Revisit.** If 504s during deploys hurt, add a second worker on the query topics before adding a consistent-query mode. Consistent query needs the sticky worker's in-flight task, which this cache does not keep.

## 14. Version markers in history

**Context.** Shipping a new order of steps breaks replay of executions that already recorded the old order. Rewriting old events is forbidden.

**Decision.** `Workflow.getVersion(changeId, minSupported, maxSupported)` emits `RECORD_MARKER` only when replay is past recorded commands, and then it records `maxSupported`. If the next recorded command is that marker, it returns the recorded version. If history at that position has no marker, it returns `Workflow.DEFAULT_VERSION` (`-1`) and emits nothing, so later commands keep their positions. The engine stores `MARKER_RECORDED` with the change id in `step_name` and the version in `attempt`. The marker is one event inside the workflow-task completion, so it does not add its own `@Version` increment. A version outside `[minSupported, maxSupported]` fails the task with `UNSUPPORTED_VERSION` and detail `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`. The execution stays open. `Workflow.patched` is `getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION`.

`OrderWorkflowImpl` does not call `getVersion`, so `ORDER` versions stay 11, 3, and 11. `VersionedOrderWorkflow` and `OrderChange` live in worker main sources (`CHANGE_ID` is `order-notify-before-ship`). They are not on the test classpath only. Tests deploy them through `OrderChange`. The default decider stays `OrderWorkflowImpl`.

**Alternatives.** A `definition_version` branch inside the engine. Rewrite history. Fail all old executions on deploy.

**Trade-offs.** The author has to leave the `getVersion` call in the source forever for executions that recorded the marker, and must not insert it at a different command position. Removing the call while history has the marker is `NON_DETERMINISTIC` (`WorkflowTaskTest.markerIsAppendedWithTheTaskAndOmittingItFailsWithoutClosing`). `definition_version` on the instance is still `OrderWorkflowDefinition.version()` which returns 1. It is not the marker. The marker is per change id, in the event.

**Temporal.** `Workflow.getVersion` and `patched` are the same API. Temporal records a marker event. A worker binary that cannot handle the recorded version fails the task. This project copies that, including `DEFAULT_VERSION` of -1.

**Revisit.** When many change ids pile up, continue-as-new onto a workflow that no longer contains the old branches. Do not delete marker events.

## 15. Child and continue-as-new commit on the parent's shard

**Context.** A child is a new run. The natural shard key is `floorMod(childId.hashCode(), shardCount)`, which is often a different shard from the parent. Two shards means two leases, and one local transaction cannot fence both. A crash between "parent recorded CHILD_WORKFLOW_STARTED" and "child row inserted" leaves a parent waiting for a child that does not exist.

**Decision.** `LinkedExecutions.startChild` and `continueAsNew` run inside the caller's transaction (`@Transactional(MANDATORY)`). The new run's `shard_id` is copied from the caller. It may disagree with `ShardOwnership.shardOf` of the new id. `V13__shard_ownership.sql` says changing the shard count for a database that already has executions is not supported. The new run is inserted at version 0 with `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED` only. Its task token is not minted in that transaction. `TaskAttempts.mintWorkflow` flushes, and a flush of the parent's dirty row would bump `@Version` a second time. The first publish of the new run mints the token. `lineage_id` ties a continue-as-new chain. `GET` of an id returns that run. `continuedWorkflowId` and `continuedFromWorkflowId` are the links. Pending timers are deleted. Signals already recorded stay on the closed run. Stickiness is not copied. The smaller run id is locked first when a child close also updates the parent (`lockForDecision`).

A transfer-task outbox was rejected in the class comment: the parent event and the new run commit together, and that transaction can fence only one lease.

**Alternatives.** Transfer task: commit the parent event, then a scanner admits the child on its own shard. Two-phase insert. Put every execution on shard 0.

**Trade-offs.** A hot parent pins its children and its continued runs to one shard. That shard's owner does all of their appends. Failover of that one lease moves the whole family. Load does not spread with child ids. The crash rule is the reason. `ChildWorkflowTest.restartAfterChildStartDoesNotDuplicateTheChild` is the test: a restart leaves one child.

**Temporal.** Cross-shard children use a transfer task and the child's own shard. The history service accepts a short window and a recovery task. This project is one Postgres and chose the crash rule over the spread. Revisit when one parent's shard is the bottleneck, and accept a transfer task with its own recovery scanner.

**Revisit.** That sentence is the revisit. Do not add the transfer "for completeness" while the single-transaction rule is the one the tests lock in.

## 16. Visibility is an async index fed by tasks

**Context.** List-by-type and list-by-status cannot scan `workflow_event`. Point GET is already the projection. A list that joins the projection on the request thread competes with appends.

**Decision.** Each `WorkflowHistory.append` and `persist` calls `VisibilityTaskWriter.enqueue` after the fence. Repeated enqueues for the same workflow id replace the pending snapshot, so `beforeCommit` inserts one `visibility_task` per workflow id (`V12__visibility.sql`, `shard_id` added in `V13`). A child start or continue-as-new enqueues the caller and the new run, so that transaction inserts two. `VisibilityIndexer` runs on the `visibility-` thread, interval `workflow.visibility.interval-ms` (default 1000), batch `workflow.visibility.batch-size` (default 100). It drains tasks for shards this process holds and upserts `workflow_visibility`. An older `event_id` does not overwrite a newer row. There is no high-water mark: a task that commits later is still applied. The list can lag `GET` by id. `GET /api/v1/workflows` reads the index. Filters are `type`, `status`, `startTimeFrom` inclusive, `startTimeTo` exclusive, `pageSize` 1..100 (default 100, `VisibilityQuery.DEFAULT_PAGE_SIZE` and `MAX_PAGE_SIZE`), and an opaque `nextPageToken`. The list does not return input, output, or the idempotency key. `close_time` is set for terminal rows, including `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED`. A child row copies `parent_workflow_id`. The index update does not change `@Version`.

**Alternatives.** Elasticsearch. List the projection directly. Synchronous upsert in the append transaction.

**Trade-offs.** The list is stale by about one indexer pass, and longer if the indexer is behind. A task that fails stays until the next pass. Search is equality and time range, not full text. Elasticsearch was refused with the rest of the "photograph well" stack. Synchronous upsert would lengthen the shard lock.

**Temporal.** Visibility is a separate store (standard visibility in the DB, advanced visibility in Elasticsearch). It lags history. This project has the standard-visibility shape and not the advanced one.

**Revisit.** When operators need search attributes or full text. Add columns or a second index then. Do not make the list the source of truth.

## 17. Shard lease and epoch fencing

**Context.** Two engines appending one execution fork `event_id`. Consensus (Raft) elects a leader for a log. Kafka partition ownership elects a consumer. Both are real designs. This database is already the log.

**Decision.** `shard_lease` (`V13`) holds `owner_id`, `epoch`, and `leased_until`. `epoch` starts at 1 and increments on acquire, steal, and release. Renewal does not increment it. `ShardOwnership.fence`, inside the append transaction, locks the row and appends only when `owner_id` is this process, `epoch` equals the local epoch, and `leased_until` is after the engine clock. The stored `leased_until` does not have to equal the local instant. Otherwise `ShardNotOwnedException` rolls the transaction back. `workflow.shard.count` defaults to 16 and must be 1..4096. New HTTP ids use `Math.floorMod(UUID.hashCode(), count)` and are chosen among shards this process holds (`workflowIdOnHeldShard`, up to `count * 64` candidates). Children copy the parent's stored shard. `workflow.shard.prefer` blank means every shard. A missing non-preferred row is left alone for one lease period so two processes starting together do not both grab every shard. Another process with the same `owner_id` does not adopt a live epoch it did not store (`ShardOwnershipTest.secondProcessWithTheSameOwnerIdDoesNotAdoptALiveEpoch`).

Graceful `shutdown` clears `owner_id` and increments `epoch`. `crash` clears the local map and does not update the row. A renew or acquire that observes `crashed` sets the transaction rollback-only, so a dying process cannot extend `leased_until`.

`docker-compose.yml` starts one `engine` service and does not set `replicas`. `docs/production.md` says `replicas: 2` without disjoint `prefer` ranges makes two processes fight.

**Alternatives.** Raft or another consensus group per shard. Give each shard a Kafka partition and treat the assigned consumer as the owner. `SELECT FOR UPDATE SKIP LOCKED` on current-state rows (Phase 9, not planned). One engine forever.

**Trade-offs.** The lease is a time-bounded lock, not a quorum. Clock skew can steal early. The epoch makes that steal safe: the old writer fails the fence. There is no membership protocol. Adding a third process means editing `prefer` ranges. Failover waits out `workflow.shard.lease-ms` (default 30000) unless the owner shut down cleanly. Every engine reads every result (per-owner consumer groups). That is the cost of not tying ownership to a partition assignment, which would drop results for shards the process holds if the partition were assigned elsewhere.

**Temporal.** `rangeId` on the shard info is this `epoch`. A shard controller steals shards whose heartbeats stopped. Matching is a different service. Here the engine is frontend and history together, the `shard-lease-` thread is the heartbeat, and each process tries to acquire on its own tick. There is no separate controller.

**Revisit.** When the set of engines changes often enough that static ranges cause incidents. A controller is the next step. Do not switch ownership to Kafka partitions. The partition assignment is not the fencing token, and `auto-offset-reset: earliest` plus a random owner id would replay results the fence already knows how to drop.

## 18. Retry policy: the server records only the final attempt

**Context.** Users want backoff without a history event per try. A history event per try would change `@Version` and would force the workflow function to observe failures it asked the server to swallow.

**Decision.** A `RetryPolicy` on the schedule command is optional. Null means one attempt (`ORDER` sends null). `maximumAttempts` is the total, including the first. Zero means no cap. After attempt `n` fails with a retryable error, the next wait is `initialIntervalMillis` for the first retry, then the previous delay times `backoffCoefficient` (at least 1), capped at `maximumIntervalMillis` (`ActivityRetries.backoffMillis`, `RetryPolicy` compact constructor). `nonRetryableErrorTypes` match the activity error type, or the error text when no type was sent. The engine clock decides the wait. Intermediate state is `activity_retry` (`IN_FLIGHT` or `WAITING`). History gets one `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, or `ACTIVITY_TIMED_OUT`, and that event's attempt is the attempt that finished. `Phase23LifecycleTest.retryPolicyRecordsOnlyTheFinalAttempt` expects one `ACTIVITY_COMPLETED` at attempt 3. A `WAITING` row survives restart and is published by the owner (`retryScheduleSurvivesRestart`).

**Alternatives.** Retry inside the workflow function (every failure is an event). Retry inside the stub with `Thread.sleep`. Record every attempt as `ACTIVITY_FAILED` and let the function ignore them.

**Trade-offs.** The workflow cannot branch on "the second try failed." It sees the final outcome. Operators who want each try look at `activity_retry` while it exists, and at worker logs after `finish` deletes the row. A non-retryable type and `maximumAttempts` both stop the schedule. The backoff is not compared by `CommandMatcher`, so a worker that changes the policy on replay still matches the old schedule event. The recorded schedule is the one that was accepted. Later code that sends a different policy does not rewrite the row for an activity already scheduled. The new policy applies to a new schedule command.

**Temporal.** Server-side retry with the policy on the activity options, and one activity result in history, is the default. Heartbeat timeout is a retryable failure. This project does the same with `activity_retry`.

**Revisit.** If a workflow must count tries, record a marker or stop using server retry and catch `ActivityFailure` per call. Do not emit an event per try and also keep the policy. That double-counts.

## 19. Heartbeats are not history

**Context.** A long activity needs a liveness signal. Writing each heartbeat as an event bloats history and bumps `@Version` on a progress ping.

**Decision.** The worker calls `ActivityHeartbeats` while `execute` runs. `ActivityHeartbeatClient` publishes `activity.heartbeats`, keyed by the task token, and waits `workflow.heartbeat.timeout-ms` (default 5000) for `activity.heartbeat.results`. A missed reply returns false and the activity continues. `HeartbeatListener` calls `WorkflowExecutor.heartbeat`, which updates `activity_retry.last_heartbeat_at`, `heartbeat_details`, and `workflow_step.heartbeat_deadline_at`. It does not append. A non-owner acknowledges and does not reply. `HeartbeatDecision.REJECTED` is `(false, false)` for an unknown token. `CLOSED` is `(false, true)`. An accepted beat is `(true, cancelRequested)` from `workflow_instance.cancel_requested`. The deadline comes from the schedule command. Null means no heartbeat deadline. `ORDER` sends null. A due `heartbeat_deadline_at` fails the attempt with `HEARTBEAT_TIMEOUT`. If the start-to-close deadline is also due, the heartbeat error wins (`applyTimeouts` tests it first). The final history event is still `ACTIVITY_TIMED_OUT` with that error string.

**Alternatives.** Heartbeat events in `workflow_event`. A column updated by the worker's database connection. TCP keepalive.

**Trade-offs.** You cannot replay "the activity was at byte 40" from history. The details live until the retry row is finished. A lost heartbeat does not fail the attempt by itself. The deadline does, on the engine clock. The worker wait of 5 seconds is not that deadline.

**Temporal.** Heartbeats are recorded on the activity info and reset the heartbeat timer. They are not workflow history events. Same split.

**Revisit.** If auditors need the details, copy the last details onto the final `ACTIVITY_TIMED_OUT` or `ACTIVITY_COMPLETED` detail field. Do not insert one event per beat.

## 20. Cancel is cooperative. Terminate is immediate

**Context.** A user wants to stop a run. Sometimes the workflow should compensate. Sometimes the operator wants the record closed even if the worker is stuck.

**Decision.** `POST /api/v1/workflows/{id}/cancel` calls `CancelWorkflowService` and then `WorkflowExecutor.cancel`. The first request on an open execution this process owns appends `WORKFLOW_CANCEL_REQUESTED` and returns HTTP 202. A second request while that event is pending returns HTTP 200 and appends nothing. Closed, including `CONTINUED_AS_NEW`, is HTTP 409 when the owner handles it. Unknown id is 404. A non-owner is 503 and appends nothing. The SDK throws `CanceledFailure` (message `CANCELED`) at the next activity, sleep, await, or child wait whose result is not yet recorded, when the cancel request is visible. `Workflow.runDetached` is the cleanup scope. `OrderWorkflowImpl` compensates and closes with `CANCEL_WORKFLOW`, which becomes `WORKFLOW_CANCELED` and status `CANCELED`. A parent parked on a running child closes and abandons the child.

`POST .../terminate` appends `WORKFLOW_TERMINATED` and sets `TERMINATED` in that transaction (HTTP 202). Workflow code does not run. The transaction deletes `workflow_timer` rows and `activity_retry` rows and consumes tokens. Running steps become `FAILED` with error `TERMINATED`. A late result appends nothing. `Phase23LifecycleTest.terminateDiscardsALateActivityResult` and `terminateDeletesTimersAndStopsRetries` cover that. The same 404, 409, and 503 rules apply. The current run of a continue-as-new chain is addressed by its own id. Cancel or terminate of the closed predecessor is 409.

**Alternatives.** Cancel that immediately closes, the way terminate does. Terminate that waits for the workflow to notice. One endpoint with a flag.

**Trade-offs.** Cancel waits for a workflow task. A stuck worker waits out `workflow.workflow-task.timeout-ms` and retries until some worker runs the function and hits `CanceledFailure`. Terminate does not wait, and it does not run compensation. Money that moved stays moved. The status spelling is `CANCELED` (one L) on the enum, the check constraint, and the event `WORKFLOW_CANCELED`. There is no `CANCELLED`.

**Temporal.** Cancel is a request the workflow handles. Terminate closes the execution in the server. Parent close policy decides the children. This project implements both closes and hard-codes abandon (entry 21).

**Revisit.** If operators need terminate to compensate, they want cancel, or a workflow that records its own cleanup on a timer. Do not make terminate run the function. That is cancel with a new name.

## 21. Parent close policy is abandon

**Context.** Temporal lets a parent choose `ABANDON`, `REQUEST_CANCEL`, or `TERMINATE` for children when the parent closes. The choice changes whether a cancel of the parent is one write or a fan-out.

**Decision.** There is no `ParentClosePolicy` enum. `LinkedExecutions` and `WorkflowExecutor` hard-code abandon. Cancel of a parent appends `WORKFLOW_CANCEL_REQUESTED` on the parent only. Terminate of a parent fences the shared shard once, writes `WORKFLOW_TERMINATED` on the parent, and does not write the child. `ChildWorkflowTest.cancelParentAbandonsTheRunningChild` and `terminateParentAbandonsTheRunningChild` assert the child history gains neither event. A later child result is not appended to a parent that is already closed. A child that is still running keeps running.

**Alternatives.** `REQUEST_CANCEL` and `TERMINATE` as policies on `StartChildWorkflowAttributes`. Always cancel children. A second transaction per child.

**Trade-offs.** Abandon is the only policy that fits one fenced transaction without writing the child. Request-cancel would append on the child too. The child shares the shard, so the lock order could allow it, and the project still does not do it. The reason is the product rule, not a missing column: a parent close must not surprise a child that has its own activities in flight. Operators who need the child to stop cancel the child's id.

**Temporal.** The default parent close policy in many SDKs is terminate, which is the opposite of this default. Interviews should say that out loud. This repository chose abandon so Phase 23 could ship cancel and terminate without a child fan-out, and the tests lock the choice in.

**Revisit.** When a caller must pass a policy. Add the attribute, default it to abandon so old histories still match, and write the child only in the same fenced transaction. Do not invent a second lease for it.

## 22. API keys, not JWT or mTLS to the engine

**Context.** The HTTP API had no credential through Phase 21. A laptop demo and a later deployment both need a check that does not require an identity provider on day one.

**Decision.** `ApiKeyAuthFilter` (`@Order(HIGHEST_PRECEDENCE)`) matches `/api/v1`. Missing, malformed, or unknown `Authorization: Bearer` is HTTP 401 body `{"error":"Unauthorized"}` and `WWW-Authenticate: Bearer`. Tokens come from `workflow.auth.api-keys` (`WORKFLOW_AUTH_API_KEYS`). There is no default in the packaged YAML. An empty list throws `IllegalStateException` at filter construction: `workflow.auth.api-keys is empty; refusing to serve /api/v1 without a credential`. Comparison is SHA-256 of the token, not a string equals that short-circuits on the first byte (`ApiKeyAuthFilter`). The credential is not logged. Rejection logs `path` and `reason`. `/actuator/health` is outside the prefix. `/scalar` and `/v3/api-docs` are outside it too. `writeDenial` can emit `{"error":"Forbidden"}` for 403. The filter's request path calls it with 401 only. Keys are full access. There is no per-route role and no namespace on the key.

`BodySizeFilter` is `HIGHEST_PRECEDENCE + 1`, so it runs after auth. `MAX_BYTES` is 65536. An anonymous body over that limit is 401, not 413. An authenticated body over the limit is 413 `Payload Too Large`. `BodySizeFilterTest` allows a body of exactly 65536.

**Alternatives.** JWT validation against an issuer. mTLS at the engine port. A session cookie. No auth, which is what Phase 1 shipped.

**Trade-offs.** A shared bearer is a password. Rotation means editing the list and restarting, unless the process is given a new value and restarted. There is no expiry and no audience. Anyone with the key can start, signal, cancel, terminate, query, and list. 403 is reserved for a later check (the namespace design in `docs/production.md`) and is not produced today. The key is enough for a single-tenant demo and the wrong tool for many teams.

**Temporal.** The frontend supports mTLS and authorizers, and namespaces scope the credential. This project has neither. The filter is the seam where a namespace check would run after the token matches.

**Revisit.** When more than one tenant shares the process. Bind a key to a namespace and return 403 for the wrong one. JWT is worth it when the issuer already exists. Do not add JWT and keep a default token in the YAML.

## 23. TLS stops at the edge proxy

**Context.** Callers should not speak cleartext to the API. Terminating TLS inside the engine means the engine manages certificates, and the laptop run publishes port 8080.

**Decision.** `docker/caddy/Caddyfile` listens on `:8443`, TLS files `/certs/localhost.crt` and `/certs/localhost.key`, and `reverse_proxy engine:8080`. `auto_https` is off. The admin endpoint is off. `docker-compose.yml` publishes `127.0.0.1:8443:8443` on the `edge` service and does not publish the engine port. Certificates come from `scripts/generate-dev-certs.sh` and are gitignored. Compose health of the engine is a TCP check to `127.0.0.1:8080` inside the container, not an HTTPS check. Host-side `mvn spring-boot:run` still listens on 8080 without TLS. That path is for development. The Compose path is the one that terminates TLS.

**Alternatives.** TLS in Spring Boot (`server.ssl`). A service mesh. No TLS.

**Trade-offs.** Traffic between Caddy and the engine is HTTP on the Compose network. Anyone who can join that network can skip the proxy. The certificate is a local demo certificate. It is not a production CA. `docs/production.md` says so. Kafka in Compose is `PLAINTEXT` (`KAFKA_LISTENERS` includes `PLAINTEXT://:19092` and `PLAINTEXT_HOST://:9092`). TLS on HTTP does not protect the broker.

**Temporal.** Production frontends terminate TLS, often at a proxy or in the process, and the inter-service RPCs are mTLS. This Compose file only does the public HTTP edge.

**Revisit.** When the engine port must not be reachable as HTTP even on the Compose network, terminate TLS in the engine or encrypt the hop. Do that in the same change that stops publishing a demo key.

## 24. Split database roles

**Context.** Flyway needs to create tables. The process that serves traffic should not. Using the Postgres bootstrap user for both makes a SQL injection, or a bug, into a schema change.

**Decision.** Compose init scripts create `workflow_migrator` and `workflow_runtime` (`docker/postgres/init-engine-roles.sh`) and `worker_migrator` and `worker_runtime` (`init-worker-roles.sh`). The bootstrap user is `postgres` and is not in `application.yml`. The datasource user is the runtime role. Flyway uses `SPRING_FLYWAY_USER` when set (`workflow_migrator` / `worker_migrator`). Unset, tests keep the datasource user so Testcontainers can migrate as the superuser they created. `engine-privileges.sql` grants the runtime role DML on tables the migrator creates later (`ALTER DEFAULT PRIVILEGES`), and `USAGE` on the schema without `CREATE`. `V14` revokes `workflow_runtime` on `flyway_schema_history` when the role exists. `RuntimeRolePrivilegeTest` asserts the runtime role cannot `CREATE TABLE` and that Flyway as the migrator still applies. The current engine migration version is 15. The worker chain is 3.

Demo passwords in Compose (`workflow_runtime`, `workflow_migrator`, `worker_runtime`, `worker_migrator`, `postgres`) and the API key `local-demo-key` are local-only.

**Alternatives.** One superuser. A role that can DDL at runtime so the app can "self-migrate." Row-level security.

**Trade-offs.** DML includes `UPDATE` and `DELETE` on `workflow_event`. A stolen runtime password can rewrite history. The mitigation that is actually shipped is "the application code does not." A stricter grant (`INSERT` only on `workflow_event`) would match the comment and would break any future legitimate update. There is no legitimate update today. That grant is the obvious hardening, and it is not what `engine-privileges.sql` does. Say that in an interview.

**Temporal.** Persistence users are an operator concern. The server does not connect as a superuser in a hardened install. Same direction, less of it here.

**Revisit.** Revoke `UPDATE` and `DELETE` on `workflow_event` for `workflow_runtime` when a test proves the running engine never needs them. Do it as a privilege change with `RuntimeRolePrivilegeTest` extended, not as a comment.

## 25. What was deliberately not built

These are in `docs/production.md` or in `AGENTS.md` as refused. None of them have a class.

| Item | Why it is absent |
|---|---|
| Namespaces | One deployment is one tenant. Idempotency keys are global. The design (a `namespace` column, key scoped to `(namespace, idempotency_key)`, 403 for the wrong key) is written and not migrated |
| Retention and archival | `workflow_event` is kept for the life of the database. The sweeper and the blob store are design-only. Continue-as-new is the mechanism that is actually in the code for bounding one run |
| CI | The gate is `mvn test` on a laptop with Testcontainers. No workflow file runs it |
| More than one Compose replica | Phase 21 works. `ShardOwnershipTest` runs two contexts. `docker-compose.yml` starts one `engine`. `replicas` above 1 without disjoint `workflow.shard.prefer` ranges thrashes the lease |
| Kafka SASL | Compose and Testcontainers use a plaintext broker. A SASL Compose file would not be what `mvn test` runs |
| Phase 11 metrics | Actuator exposes `health` only (`management.endpoints.web.exposure.include: health`). No Prometheus, Jaeger, or Micrometer dashboard. `WorkflowApiTest` expects `/actuator/env` and `/actuator/heapdump` to be absent |
| A real outbox relay | Drawn in `docs/architecture.md` as planned. `KafkaTaskPublisher` says there is no outbox row |
| gRPC long-poll | Phase 12 withdrawn. Kafka remains the carrier |
| Phase 8 split services, Phase 9 `SKIP LOCKED` | Not planned. One worker process. Shard ownership replaced the multi-engine current-state design |
| Phase 4 | Skipped. `docs/architecture.md` still names the scope that was not built: harden the worker port (contract tests for `Activity`, no leftover `stub` imports, document the Phase 5 rewrite). PR-07 is that item. It was skipped because the Phase 1 seam was already clean |
| Phase 10 | Withdrawn |
| Visual designer, BPMN, a DSL | Refused. The workflow is Java |
| Spring Statemachine | Refused. The state machine is the tables plus `WorkflowExecutor` |
| Elasticsearch, Redis, a service mesh, a Kubernetes operator | Refused. They do not answer the crash question |
| XA | Refused permanently |
| `?wait=` on POST | Refused. Clients poll GET |
| A `TIMED_OUT` status | Refused. Timeouts are events and error strings |
| Server-side sandbox stronger than replay | Listed as still not in the code. The SDK does not block `System.currentTimeMillis` |

Phases 8 and 9 are not waiting. `AGENTS.md` says Phase 15 and Phase 21 replace them. There is no later clone phase on the roadmap after 23.

## 26. A few decisions that look small and are not

**Server-generated UUID, required idempotency key.** The primary key is not a client business id. `idempotencyKey` is required, 1..128 characters. Missing, blank, or longer is HTTP 400. The unique index is `uq_workflow_instance_idempotency_key`. Concurrent posts: one insert wins and submits once. Phase 20 lists executions and does not add lookup-by-key, so the key stays required. Temporal uses a client workflow id as the idempotency key inside a namespace. This API generates the id and keeps the key separate so a client crash during POST still has a handle.

**Admit-then-run, no wait flag.** `POST` returns 201 with the admit snapshot (`PENDING`, `version` 0) or 200 for an existing key. The executor is not on the request thread. A `?wait=true` flag would freeze "POST is complete" into the API. Curl is POST then GET.

**Orchestration, not choreography.** One engine decides the next workflow task. Activities do not subscribe to each other. A worker may call anything it wants inside an activity. The engine does not see that call. That is the Temporal activity boundary.

**Java workflow code, not JSON or BPMN.** `OrderWorkflowImpl` is the saga. `OrderWorkflowDefinition` is the projection layout (`version()` returns 1, queues `order-workflows` and `order-activities`). The definition does not choose the next step.

**Inter-step I/O does not chain outputs.** Every activity receives `workflowInputJson` re-serialized from `input_json`. `stepInputJson` is null. On `WORKFLOW_COMPLETED`, `WorkflowProjection` sets instance `output_json` from the event payload, which is the workflow return value, not a copy of the last step row. `OrderWorkflowImpl` returns the last activity result, so that payload equals the last step output for `ORDER`. A timer-only completion such as `TimerSignalWorkflow` can complete with a payload and no steps. On `WORKFLOW_FAILED`, including `COMPENSATED`, and while the run is open, instance `output_json` is null. JSONB will not preserve the HTTP bytes. Chaining step outputs was a product decision left closed so the engine does not become a data pipeline.

**Stubs, and `failAt` only on the worker `test` profile.** The five activities return canned JSON. They do not check stock or charge a card. `failAt` is a demo backdoor. Unknown `failAt` succeeds every step. The engine does not interpret it.

**Module split.** `engine-api` is JDK only. `workflow-sdk` depends on `engine-api`. The worker depends on both. The engine must not depend on the SDK. `WorkflowExecutorPackageTest` reads bytecode of `runtime` and `history` and rejects references to `com.workflowengine.worker`, `com.workflowengine.sdk`, or `activity/stub`. Maven `groupId` is `com.workflowengine`, version `0.1.0-SNAPSHOT`. The parent POM imports the Spring Boot 4.1.x BOM and is not `spring-boot-starter-parent`, so `engine-api` stays a plain jar.

**Spelling.** `CANCELED` has one L, in `WorkflowStatus`, in `chk_workflow_instance_status`, and in `WORKFLOW_CANCELED`. US spelling everywhere else.

## How to defend the set

The decisions fall into three groups an interviewer can remember.

1. **The record.** Postgres history, a projection in the same transaction, Kafka as a carrier, no XA, one append transaction, a fence then a row lock, `@Version` as a count rather than a fence.
2. **The replay.** Positional commands, a deterministic SDK that re-runs on a pool of 8, sticky cache of events, tokens in Postgres, worker-side idempotency in another database, timers and heartbeats and retries as rows, markers so code can change, children on the parent's shard.
3. **The box it runs in.** One shard owner per execution, API keys, TLS at Caddy, DML-only roles, and an explicit list of what a Temporal cluster has that this repository documented and did not build.

Group 1 is why a crash leaves a true story. Group 2 is why workflow code can be written as code. Group 3 is why the repository can say "production-style" and still be honest about namespaces, archival, CI, SASL, and a second Compose replica. The next chapter turns those groups into questions.


