# 7. Failure and recovery

This chapter is the crash contract of the running system. Read it after [04-history-and-commands.md](04-history-and-commands.md) and [05-flows.md](05-flows.md). The decisions behind the contract are in [08-decisions.md](08-decisions.md). Schema names are in [03-data-model.md](03-data-model.md). Topics and HTTP routes are in [06-transport-and-api.md](06-transport-and-api.md).

PostgreSQL is the source of truth. Kafka carries tasks and results and is allowed to deliver them more than once or not at all. A crash is repaired by reading committed rows, not by replaying a broker log as history. Temporal's history service has the same split: the history shard is the record, and the matching service and the workers are at-least-once. This project keeps that split inside two Spring Boot processes.

Early sections of `docs/architecture.md` still describe the Phase 1–3 state machine (an in-process invoker, a scanner that increments `attempt`, a poller that writes instance `FAILED` directly). The classes below replaced that machine in Phases 13–23. Where those sections disagree with the methods named here, the methods are the contract.

## Transaction model

Four rules cover every write.

1. **Admit, then run.** The HTTP thread commits the execution, returns, and only then asks a pool thread to publish the first workflow task.
2. **Commit, then invoke or publish.** No workflow transaction stays open across an activity call or a Kafka `send`.
3. **One append transaction per transition.** That transaction fences the shard, locks the instance, and appends one or more events. `@Version` rises by one.
4. **No XA.** The engine database and the worker database never enlist in one transaction. Kafka is not a transaction participant either.

### Admit-then-run

`StartWorkflowService.start` (`engine/src/main/java/com/workflowengine/application/StartWorkflowService.java`) runs on the HTTP request thread. It does not carry a class-level `@Transactional`.

The admit transaction (`insert`) does all of the following before it returns:

- `ShardOwnership.fence` locks `shard_lease` for the new id's shard.
- Inserts `workflow_instance` as `PENDING`, `version = 0`, `current_step` null, `definition_version` from the definition (`OrderWorkflowDefinition.version()` returns `1`), `shard_id` stored, `lineage_id` equal to the new id.
- Inserts one `PENDING` step per forward activity, `attempt = 0`. `ORDER` has five: `CREATE_ORDER`, `RESERVE_INVENTORY`, `PROCESS_PAYMENT`, `CREATE_SHIPMENT`, `SEND_NOTIFICATION` (`OrderWorkflowDefinition.steps`).
- Prepares `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED` (attempt 1) and persists them on the same insert, so the row is written once at version 0. The events are not a second version bump.
- `TaskAttempts.mintWorkflow` inserts the first `task_attempt` token.
- `VisibilityTaskWriter` enqueues one `visibility_task` in `beforeCommit` of that same transaction.

`WorkflowHistory.prepare` plus `persist` is the admit path. Later transitions use `WorkflowHistory.append`.

After commit, only the INSERT winner calls `WorkflowDispatcher.submit`. A unique violation on `uq_workflow_instance_idempotency_key` reloads the existing row, returns `created = false`, and does not submit. The controller turns `created = true` into HTTP 201 with the in-memory admit snapshot (`status=PENDING`, `version=0`). It does not reload. A fast executor must not change the 201 body. An idempotent retry is HTTP 200 with the stored snapshot, which may already have moved past `PENDING`.

`WorkflowDispatcher` (`engine/src/main/java/com/workflowengine/runtime/WorkflowDispatcher.java`) keeps an in-memory inflight set so the scanner cannot start a second `WorkflowExecutor.run` for an id this process is already dispatching. The set is empty after a restart, so leftovers are submitted again. The run executes on the `workflow-` pool (`WorkflowExecutionConfig.workflowTaskExecutor`: core 4, max 8, queue 100, daemon threads, no wait on shutdown).

`ShardOwnership.workflowIdOnHeldShard` picks the new id so `Math.floorMod(id.hashCode(), workflow.shard.count)` is a shard this process currently holds. Default count is 16 (`workflow.shard.count`). If this process holds no shard, a new key throws `ShardNotOwnedException` (HTTP 503). An existing key is still returned, and that path does not acquire a lease.

### Commit before invoke, commit before publish

`WorkflowExecutor` (`engine/src/main/java/com/workflowengine/runtime/WorkflowExecutor.java`) builds its own `TransactionTemplate`. There is no class-level `@Transactional` on `run`, and `run` does not call an activity. The engine process does not contain the activity stubs.

`KafkaTaskPublisher` publishes only after the scheduling transaction has committed. `send` waits up to 10 seconds for the producer future (`acks: all` in `engine/src/main/resources/application.yml`). That wait is a broker acknowledgement. It is not a worker result, and it is not inside the database transaction.

There is no outbox table. The class comment on `KafkaTaskPublisher` says so. A task that committed and was never acknowledged by the broker stays outstanding in `workflow_instance.workflow_task_scheduled_event_id` or in a `RUNNING` step. `RecoveryScanner` republishes it. That scanner is the substitute for an outbox relay.

Two other same-transaction side tables play a narrower outbox role:

- `visibility_task`, inserted by `VisibilityTaskWriter` in `beforeCommit` after the shard fence. A rolled-back fence leaves no visibility row. The insert uses a client-generated id and does not touch `workflow_instance`, so `@Version` does not rise a second time.
- `activity_completion` in the worker database (`worker/src/main/resources/db/worker/V1__activity_completion.sql`, plus `task_token` in `V2` and `error_type` in `V3`). `ActivityIdempotencyStore.record` commits that row after `execute` returns and before `TaskListener` publishes `activity.results`. The worker database is a different Postgres (`localhost:5433` in `worker/src/main/resources/application.yml`). It is not enlisted with the engine database.

`LinkedExecutions` admits a child or a continue-as-new run in the parent's append transaction, on the parent's stored `shard_id`. That is one local transaction, not XA, and it is why a transfer-task outbox was rejected: a transfer would be a second transaction that can fence only one lease. See [08-decisions.md](08-decisions.md).

### One append transaction, fence then instance lock

Every transition that records history is one transaction that appends at least one `workflow_event` row. Identity is the primary key `(workflow_instance_id, event_id)` (`V5__workflow_event.sql`). `event_id` starts at 1 (`chk_workflow_event_id`). The same transaction runs `WorkflowProjection`, which updates `workflow_instance` and `workflow_step`. Because the projection changes `last_event_id`, JPA `@Version` on `WorkflowInstanceEntity.version` increases by exactly one. A discarded message appends nothing and leaves `version` unchanged. Do not also write `version = version + 1` in SQL.

`WorkflowExecutor` javadoc says both "locks the instance row first" and "fences the stored shard first." The method order is the second sentence. `fenceStored` calls `ShardOwnership.fence` before `EntityManager.find(..., LockModeType.PESSIMISTIC_WRITE)` (`lockOpen`, `lockForDecision`, `buildWorkflowTask`). `fence` locks `shard_lease` with `PESSIMISTIC_WRITE`. It throws `ShardNotOwnedException` when `owner_id` is not this process, when `epoch` is not the local epoch, or when `leased_until` is null or not after the engine clock. `leased_until` does not have to equal the local instant. A local lease that is already past `now` is dropped before the row lock, and that path does not call `dropEpoch`. That exception rolls the transaction back. Nothing is appended, no token is minted, and no visibility task survives.

After the fence, the instance row is locked for the rest of the transaction. A child close locks the parent as well, smaller UUID first (`lockForDecision`), so a parent decision and a child completion cannot deadlock. Parent and child share the parent's shard, so one fence covers both rows.

The transactions `WorkflowExecutor` owns:

| Transaction | Method | What it appends | What it does not append |
|---|---|---|---|
| Admit | `StartWorkflowService.insert` | `WORKFLOW_ADMITTED`, `WORKFLOW_TASK_SCHEDULED` attempt 1 | No activity |
| Workflow-task completion | `onWorkflowTaskCompleted` → `applyWorkflowTaskCompletion` | `WORKFLOW_TASK_COMPLETED` and each new command event | On mismatch: `WORKFLOW_TASK_FAILED` and a retry `WORKFLOW_TASK_SCHEDULED`, and nothing for the commands |
| Cache-miss redirect | same method, `completion.cacheMiss()` | Nothing | `TaskAttempts.forceNormal`, then republish |
| Activity result | `onActivityResult` → `applyActivityResult` | `ACTIVITY_COMPLETED` or `ACTIVITY_FAILED`, and a workflow task when none is outstanding | A retryable failure: no history event. `scheduleRetry` sets `WAITING`. If that `next_attempt_at` is already due (a zero backoff), `promoteDueLocked` in the same transaction leaves the row `IN_FLIGHT` |
| Timeout | `timeoutIfDue` → `applyTimeouts` | `ACTIVITY_TIMED_OUT` on the final attempt; `WORKFLOW_TASK_TIMED_OUT` plus a retry schedule | A retryable timeout: no history event |
| Timer fire | `fireTimer` | `TIMER_FIRED` once, deletes `workflow_timer` | A non-owner leaves the row |
| Signal | `signal` | `WORKFLOW_SIGNALED` | Closed runs throw `WorkflowClosedException` |
| Cancel | `cancel` | `WORKFLOW_CANCEL_REQUESTED` once | A second cancel while open appends nothing |
| Terminate | `terminate` | `WORKFLOW_TERMINATED` | Deletes timers, retry rows, and tokens. Last event for that id |
| Heartbeat | `heartbeat` | Nothing | `ActivityRetries.recordHeartbeat` sets `last_heartbeat_at` and `heartbeat_details`. When `heartbeat_timeout_ms` is set it also sets `workflow_step.heartbeat_deadline_at` |
| Publish / republish | `run`, `republishDueActivities`, `buildWorkflowTask` | Nothing when the task is already scheduled | Reads history and publishes |

`CommandMatcher.match` is a pure function. It does not open a transaction. The completion transaction calls it and then either appends the extension or fails the task.

Open statuses are `PENDING`, `RUNNING`, and `COMPENSATING` (`WorkflowExecutor.open`). `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are left alone. After `WORKFLOW_TERMINATED` commits, a later result, timer, signal, or completion finds the execution closed or the token gone and appends nothing.

```mermaid
sequenceDiagram
  participant HTTP
  participant Admit as StartWorkflowService
  participant DB as PostgreSQL
  participant Exec as WorkflowExecutor
  participant Kafka
  participant Worker

  HTTP->>Admit: POST /api/v1/workflows
  Admit->>DB: fence shard_lease, insert PENDING version 0, two events, token
  DB-->>Admit: commit
  Admit-->>HTTP: 201 admit snapshot
  Admit->>Exec: WorkflowDispatcher.submit on workflow- thread
  Exec->>DB: fence, lock instance, read outstanding task
  DB-->>Exec: commit, no new event
  Exec->>Kafka: publish workflow task after commit
  Worker->>Kafka: workflow.task.results
  Kafka->>Exec: onWorkflowTaskCompleted
  Exec->>DB: fence, check token, lock, append events
  DB-->>Exec: commit, version plus 1
  Exec->>Kafka: publish activity tasks after commit
```

### What `@Version` counts

Happy-path `ORDER` ends at `version == 11`. `failAt=CREATE_ORDER` ends `FAILED` at 3. `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at 11. Those numbers are asserted by `TaskMatchingTest.failAtCreateOrderEndsFailedAtVersion3`, `TaskMatchingTest.failAtProcessPaymentEndsCompensatedAtVersion11`, and the happy-path assertions in `TaskMatchingTest` and `WorkflowApiTest`. A marker appended in the same workflow-task completion does not add an extra increment. A visibility insert does not either. The Phase 1–13 transition table in `docs/architecture.md` (terminal version 10, `CREATE_ORDER` failure at 2, `PROCESS_PAYMENT` failure at 6) describes the old step-by-step machine. The workflow-task machine replaced it.

## Crash matrix

Read a row as: the process or the message stops at that point; the table is what a second connection would see; the last column is what makes progress again.

| Crash point | State left behind | What detects it | How it converges |
|---|---|---|---|
| Engine dies **before** the append or admit commit | The transaction rolls back. Previous committed events stay. No new token, no visibility task from the rolled-back transaction | The client, on admit (retry the same idempotency key). Kafka, if a listener died before the offset was committed | Admit retry inserts once. A result still on the broker is applied by the owner that next holds the shard, if the token is still live |
| Engine dies **after** commit, **before** publish | History and the projection include the new events. `task_attempt` holds the token. The in-memory `publishedWorkflowTasks` map is empty after restart | `RecoveryScanner` on the owner | Republishes the outstanding workflow task, and republishes a due `RUNNING` activity at the same attempt. Appends nothing |
| Engine dies **after** publish | The worker may have the task. History already shows it scheduled | The worker's completion, or `TimeoutPoller` if nobody answers | A live token is applied once. A deadline appends a timeout or schedules a retry |
| Worker dies **during** `Activity.execute`, before `ActivityIdempotencyStore.record` | No `activity_completion` row. Engine step stays `RUNNING`, token still in `task_attempt`, `deadline_at` still in the future | `RecoveryScanner` when `next_attempt_at` is due and the deadline is not | Republishes the same attempt and the same token. The activity runs again. That second run is the at-least-once gap |
| Worker dies **after** `record` commits, **before** the result publish returns | `activity_completion` holds the result and the token. Engine step still `RUNNING` | The next delivery of that task, or a later engine republish of the same attempt | `TaskListener` finds the row and publishes it. `execute` is not called |
| Kafka redelivery of a result or a task | Depends on whether the first delivery committed | Token check on the engine; primary key on `activity_completion` in the worker | A second result with a consumed token appends nothing. A second task for a stored attempt republishes the stored result |
| Duplicate completion (same token, or a completion after the attempt finished) | First completion already committed, or the token was deleted by timeout, retry, or terminate | `TaskAttempts.find` and the step status check inside the append transaction | Log `reason=token`, `reason=not_running`, `reason=retry_phase`, or `reason=not_outstanding`. `version` unchanged |
| Stale or forged token | No matching `task_attempt` row, or the row's kind, attempt, or activity name disagrees | `applyActivityResult` and `applyWorkflowTaskCompletion` before any append | Append nothing. `WorkflowTaskTest.forgedAndStaleTokenAppendNoEvent` |
| Sticky worker gone | `workflow_sticky` still names that queue. The attempt token is unchanged | Sticky schedule-to-start deadline, or `WorkflowTaskCompletion.cacheMiss()` | `TaskAttempts.forceNormal` republishes the same attempt on the normal queue with full history. Appends nothing |
| Owner loses the lease **during** the append transaction | `fence` throws `ShardNotOwnedException`. The transaction rolls back | The next owner, after `leased_until`, or immediately after a graceful `shutdown` | The survivor's `leaseTick` increments `epoch` and finishes the execution. The stale owner writes zero events |
| Clock skew between two engines | No skew column and no NTP check. Each process compares `leased_until` and deadlines to its own `Clock` | `ShardOwnership.fence` when `epoch` is not the local epoch, or when `leased_until` is not after `now` | A peer that steals early bumps `epoch`. The old owner's next append rolls back. Worker clocks are not used for `fire_at` or `deadline_at` |
| Database unavailable | Request thread has no row. An executor or listener that already committed stays committed. An open transaction rolls back when the connection dies | `RestExceptionHandler` on the request thread. Logs on the executor, pollers, and listeners | HTTP 503 for the caller. The next scanner or listener pass retries. Kafka is not the repair |

### Engine dies before commit

Admit: no `workflow_instance` row. The client retries `POST` with the same `idempotencyKey` (required, 1..128 characters). One insert wins.

An append that was in flight (activity result, workflow-task completion, timer, signal, cancel, terminate) rolls back together with its token mint and its `visibility_task`. The previous `event_id` is still the last one. `@Version` is unchanged.

If the engine process died inside `ActivityResultListener.onResult` or `WorkflowTaskResultListener` before the listener method returned, the offset for that record is not committed by a successful return. `spring.kafka.consumer.auto-offset-reset` is `earliest`. `application.yml` sets `workflow.shard.owner-id` to `${random.uuid}`. `ShardOwnerEnvironmentPostProcessor` reads that property once per process and pins `spring.kafka.consumer.group-id` to `workflow-engine-<owner>`, `workflow.dispatch.workflow-task-results-group` to `workflow-engine-workflow-tasks-<owner>`, and `workflow.dispatch.heartbeat-group` to `workflow-engine-heartbeats-<owner>`. A new process whose owner id is not set to a stable value therefore uses new groups and reads from the earliest offset. A process restarted with the same owner id resumes the committed offsets of those groups. Applying an old result is safe: `TaskAttempts.find` rejects a token that was already consumed, and a token that is still live is applied once.

`KafkaRecordErrorConfig` is a different path from process death. Its `DefaultErrorHandler` uses the container's default backoff and then logs the record and commits the offset (`engine/src/main/java/com/workflowengine/config/KafkaRecordErrorConfig.java`). A listener failure that exhausts that handler is no longer redelivered. The Postgres row is still the repair: a `RUNNING` step or an outstanding workflow task is republished by the scanner or retried by `TimeoutPoller`. Do not describe Kafka redelivery as infinite.

### Engine dies after commit, before or after publish

`WorkflowExecutor` keeps two process-local maps: `publishedWorkflowTasks` and `activityRepublishedAt`. Both are empty after a restart. `RecoveryScanner` (`engine/src/main/java/com/workflowengine/runtime/RecoveryScanner.java`) runs on the `schedule-` thread (`WorkflowExecutionConfig.taskScheduler`, pool size 1) and once on `ApplicationReadyEvent`.

`scan` loads instances in `PENDING`, `RUNNING`, or `COMPENSATING`. It skips a shard this process does not `ownsOrPrefers`, and it skips a shard `prepareAppend` cannot fence. For each remaining execution it reads history.

- No `WORKFLOW_TASK_SCHEDULED` in history: log `reason=no_workflow_task_history` and skip. That is an execution admitted by Phase 13 code, which this scanner does not resume.
- History's outstanding workflow task disagrees with `workflow_task_scheduled_event_id`: log `reason=history_row_mismatch` and skip.
- Outstanding workflow task, this process has not published that scheduled event id, and `workflow_task_dispatch_at` is null or due: `WorkflowDispatcher.submit`.
- A step for which `WorkflowExecutor.activityRepublishDue` is true: also submit.

`activityRepublishDue` is true when the step is `RUNNING`, `deadline_at` is not due, and `next_attempt_at` is null or due. `WorkflowProjection` sets `next_attempt_at` to the engine clock plus `workflow.dispatch.republish-after-ms` (default 30000) when an activity is scheduled. A due deadline is not submitted here. `TimeoutPoller` records it.

`WorkflowExecutor.run` then publishes. It appends nothing. Activity republish is also spaced by `republish-after-ms` inside one process (`republishDueActivities`), so a scanner pass every `workflow.recovery.interval-ms` (default 2000) does not publish the same attempt on every pass. After a restart the spacing map is empty, so the first pass publishes.

A due `activity_retry` row in phase `WAITING` is not republished as the same attempt. `ActivityRetries.scheduleRetry` copies `next_attempt_at` onto the step and clears the deadlines, so `activityRepublishDue` becomes true and `run` calls `promoteDue`. That publishes the next attempt with a new token, only after `fenceStored`. `TimeoutPoller.scan` also calls `promoteDueActivityRetries` on every pass for a shard it `ownsOrPrefers`. A non-owner leaves the row `WAITING`. `@Version` does not change.

Terminal executions are not selected. An idempotent HTTP 200 does not call `submit`.

`WorkflowRecoveryTest.lostWorkflowTaskIsRepublishedFromHistoryAfterRestart` starts a new engine context against the same database. `WorkflowRecoveryTest.failedWorkflowIsNotRetriedAfterRestart` checks that `FAILED` stays `FAILED`.

### Worker dies mid-activity, or after the result is stored

`TaskListener.onTask` (`worker/src/main/java/com/workflowengine/worker/TaskListener.java`) is the activity consumer, group `workflow.worker.consumer-group` (default `workflow-worker-tasks`).

1. `ActivityIdempotencyStore.find(workflowId, stepName, attempt)`. A hit publishes the stored `ActivityCompletion`, including the token, and does not call the activity.
2. A miss binds `ActivityHeartbeatClient` for the duration of `execute`, then calls `WorkerActivityInvoker.invoke`.
3. `ActivityIdempotencyStore.record` commits `activity_completion`. Primary key is `(workflow_id, step_name, attempt)`. A concurrent insert loses on `DataIntegrityViolationException` and publishes the winner's row.
4. `publish` sends `activity.results`, key the workflow id, and waits up to 10 seconds for the broker ack.
5. The listener returns, and the container acknowledges the offset.

The worker's `KafkaRecordErrorConfig` uses the same shape as the engine: a deserialization failure is not retried; any other failure uses the container's default backoff and then the handler commits the offset. A crash of the process before `record` commits leaves no row, so the redelivery (same consumer group, offset not committed) executes again. A crash after `record` commits is recovered by the next delivery, which finds the row. `ActivityIdempotencyTest.secondDeliveryPublishesTheStoredResultWithoutExecuting` and `restartedWorkerReplaysTheStoredResult` prove those two paths with Testcontainers Kafka and Postgres, including a new worker process against the same worker database.

If the offset is committed and the result never reaches the engine, the engine still has the step `RUNNING`. `RecoveryScanner` republishes the activity task. The worker finds the stored row and publishes. The stub counter does not increase. `WorkflowDurabilityTest.committedRunningIsVisibleAndResumesAfterRestart` is the engine-side form of that story: a second JDBC connection sees `RUNNING` while the activity is blocked, and a new engine context republishes the same attempt.

`WorkerActivityInvoker` turns a lookup miss into `ActivityResult(false, null, "UNKNOWN_ACTIVITY:" + stepName)` and a thrown exception into `ACTIVITY_EXCEPTION:` plus the exception class name. Neither is thrown to the listener. The engine records them as a normal failed result when the token is live.

### Duplicate completion and a stale token

A token is `UUID.randomUUID()` stored as `task_attempt.token` (`VARCHAR(64)` primary key, `V7__task_queues.sql`). It is not derived from the workflow id. `TaskAttempts` does not log it at INFO. `find` treats null, blank, and a string longer than 64 characters as unknown.

`applyActivityResult` discards the completion, and appends nothing, when any of these hold:

- No row, or `kind` is not `ACTIVITY`, or the workflow id, attempt, or activity name disagrees (`reason=token`).
- The step is missing, not `RUNNING`, or its `attempt` disagrees (`reason=not_running`). The token is then consumed.
- `activity_retry` exists and is not `IN_FLIGHT` at that attempt (`reason=retry_phase`). The token is consumed.

A successful or final failed result appends one event, calls `ActivityRetries.finish` and `TaskAttempts.consume`, and schedules a workflow task only when none is outstanding. A retryable failure calls `ActivityRetries.scheduleRetry`, consumes the token, and appends no history event. The final event's `attempt` is the attempt that produced the outcome.

`applyWorkflowTaskCompletion` discards a workflow-task result whose token does not match (`reason=token`) or whose `(scheduledEventId, attempt)` is not the outstanding task (`reason=not_outstanding`). On success it appends `WORKFLOW_TASK_COMPLETED` and the new commands, then consumes the token unless a follow-up task was scheduled in the same transaction (the follow-up mints a new token). `hasUnseenResults` schedules that follow-up when an activity result, timeout, `TIMER_FIRED`, `WORKFLOW_SIGNALED`, `WORKFLOW_CANCEL_REQUESTED`, or a child close landed after the task's scheduled event. The worker did not see those events. The signal is not lost.

Timeout and terminate delete the token (`consumeActivity`, `consumeAll`) inside the same transaction as the history write, so a late success is an unknown token. `WorkflowTimeoutTest.overdueActivityFailsTheWorkflowAndLateSuccessIsDiscarded` and `Phase23LifecycleTest.terminateDiscardsALateActivityResult` cover that. The activity thread is not interrupted.

### Sticky worker gone

After a workflow-task completion the worker may name its sticky queue. `TaskAttempts.assignSticky` stores `workflow_sticky` (primary key `workflow_instance_id`, plus `seen_event_id` and `schedule_to_start_ms`). The timeout is the engine value `workflow.matching.sticky-schedule-to-start-ms` (default 5000), not a number the worker sends. `StickyHistoryCache` on the worker (LRU, `workflow.worker.sticky-cache-size` default 1000) stores history only, keyed by run id. It does not keep a parked workflow thread.

`TaskAttempts.routeOutstanding`, called from `buildWorkflowTask` inside a fenced transaction, sends the next task to the sticky queue and sets `schedule_to_start_deadline_at`. The published task carries only events with `event_id` greater than `seen_event_id` (`partialHistory = true`). The worker prepends its cached prefix and calls `WorkflowRuntime.decide`, which always starts the function at the first event of that combined list.

Two redirects put the same attempt back on the normal queue with full history and append no event:

- The schedule-to-start deadline is due. `routeOutstanding` calls `forceNormal`, which deletes `workflow_sticky`. `TimeoutPoller` calls `republishWorkflowTaskIfNeeded` on passes where the activity and workflow-task deadlines are not due. `TaskMatchingTest.stickyTimeoutFallsBackToFullHistoryOnTheNormalQueue` moves the engine clock rather than sleeping.
- The worker replies with `cacheMiss()`. `applyWorkflowTaskCompletion` calls `forceNormal` and returns a dispatch. If the row was already `NORMAL`, it returns `Dispatch.NONE`.

A new run id does not reuse another run's sticky row. Continue-as-new does not copy stickiness (`LinkedExecutions`).

### Owner loses the lease mid-transaction

`shard_lease` (`V13__shard_ownership.sql`) has `shard_id`, `owner_id`, `epoch` (check `epoch >= 1`), and `leased_until`. Acquiring, stealing, or releasing increments `epoch`. Renewal does not. `leased_until` is an instant from the engine `Clock`, not PostgreSQL `now()`.

`ShardOwnership.fence` holds the lease row lock until the caller commits or rolls back. The row must have this process as `owner_id`, the local `epoch`, and a `leased_until` that is after the engine clock. A mismatch on owner or epoch, or an expired or null `leased_until`, calls `dropEpoch` and throws `ShardNotOwnedException`. The append rolls back. A stale owner writes zero events and leaves no visibility task past the last committed event. `ShardOwnershipTest.staleEpochAppendsNothing` steals the epoch while renewal is paused so the local map still holds the old value.

Renewal runs on a daemon thread named `shard-lease-`, not on `schedule-`. Interval `workflow.shard.renew-interval-ms` (default 10000). Lease length `workflow.shard.lease-ms` (default 30000). Construction throws `IllegalArgumentException` if `workflow.shard.count` is outside 1..4096, if the owner id is longer than 128 characters, or if the renew interval is not shorter than the lease. `renewOne` drops that one shard's local epoch when its renew throws. `safeTick` clears the whole local map when `leaseTick` itself throws, so an uncertain tick appends nothing. Process death does not clear the row. `workflow.shard.prefer` defaults to blank, which means every shard. It is not set in `application.yml`. Tests pass an explicit range so two engines do not both try to take every shard. The row stays until `leased_until`. `ShardOwnership.crash` drops local ownership without updating the table, which is what a test uses for a hard crash. `ShardOwnershipTest.crashedOwnerLosesShardsAfterLeaseExpiryAndSurvivorFinishes` moves the `Clock` and the survivor finishes the execution. `gracefulShutdownReleasesShardsImmediately` clears `owner_id` and increments `epoch` before `shutdown` returns, so a peer can take the shard without waiting for the lease.

A non-owner acknowledges Kafka records for other shards and appends nothing. That includes workflow-task completion (and its sticky redirect and token mint), activity results, timer fire, signal, cancel, terminate, heartbeat, heartbeat timeout, and promotion of a `WAITING` retry. `ShardOwnershipTest.nonOwnerAppendsNothingOnLaterPaths` covers those paths with two engine contexts and one Postgres.

HTTP signal, cancel, and terminate from a non-owner are 503 via `RestExceptionHandler.shardUnavailable`. The shard is not acquired. A query does not take a lease and may run on any server.

### Clock skew

`WorkflowExecutionConfig.clock` is `Clock.systemUTC()` unless a test registers another `Clock` bean. Deadlines, `fire_at`, workflow-task dispatch time, retry `next_attempt_at`, heartbeat deadlines, and `leased_until` all use that clock. `TimerPoller` and `TimeoutPoller` read the same bean they stamp with. Tests move `AdjustableClock` (`engine/src/test/java/com/workflowengine/support/AdjustableClock.java`). They do not `Thread.sleep` for a deadline.

The worker clock is not consulted when `TIMER_STARTED` is appended. The engine writes `fire_at`. Command matching compares timer id and duration and does not compare the fire time (`CommandMatcher.matches`).

There is no skew measurement between two engine processes. Each compares the stored `Instant` with its own `Clock`. A peer whose clock runs ahead can treat a live lease as expired and steal it. The steal increments `epoch`. The old owner's next `fence` fails and the transaction rolls back, so the history does not fork. A peer whose clock runs behind will not steal until its clock passes `leased_until`. Step `started_at` is PostgreSQL `now()` and can disagree with the engine clock. Tests must not assert equality between those timestamps.

The worker's `workflow.heartbeat.timeout-ms` (default 5000) is how long `ActivityHeartbeatClient.beat` waits for a reply on `activity.heartbeat.results`. A missed reply returns false and the activity keeps running. That wait is not the activity heartbeat deadline. The deadline is `workflow_step.heartbeat_deadline_at`, set from the schedule command's heartbeat timeout on the engine clock (`ActivityRetries`). `ORDER` sends no heartbeat timeout, so the column stays null, and a null deadline is never due (`deadlineDue`).

### Database unavailable

On the request thread, `RestExceptionHandler` maps `DataAccessResourceFailureException`, `CannotGetJdbcConnectionException`, and `CannotCreateTransactionException` to HTTP 503 with body `{"error":"Service Unavailable"}`. The SQL text stays in the log. `ShardNotOwnedException` uses the same status and body and is not a database outage.

On the `workflow-` thread, `WorkflowExecutor.run` logs `executor infrastructure failure` with `workflowId` and stops. It does not mark the step `FAILED` and does not retry the activity inside that call. The next `RecoveryScanner` pass submits again when the database answers.

Pollers log and return. `TimeoutPoller` documents that `timeoutIfDue` logs infrastructure failures and the next poll retries. `TimerPoller` documents the same for `fireTimer`. A timer row that is still there fires once the owner can write.

A listener that cannot open a transaction throws. The error handler retries, then may commit the offset. The committed history is unchanged. When Postgres returns, the scanner republishes outstanding work and a still-live token can be completed.

`ActivityIdempotencyStore` uses the worker's `PlatformTransactionManager`. A missing worker database fails the insert. The listener does not acknowledge on that failure until the worker error handler gives up. The activity may have already run. That is the same at-least-once window as a crash before `record`.

## Timeouts

All of these are engine-clock instants except the worker's heartbeat reply wait and the producer's 10-second ack wait.

| Timeout | Where it is set | Default | What fires | What is written |
|---|---|---|---|---|
| Activity start-to-close | `ActivityOptions.startToCloseTimeout` on the schedule command. `ORDER` uses `OrderWorkflow.ACTIVITY_TIMEOUT`, `Duration.ofMinutes(5)` | 5 minutes for `ORDER`. Not a global config key | `TimeoutPoller` → `WorkflowExecutor.timeoutIfDue` | Final attempt: `ACTIVITY_TIMED_OUT` with error `TIMED_OUT` (`WorkflowExecutor.TIMED_OUT_ERROR`). A retryable attempt appends nothing: the row is `WAITING`, or `IN_FLIGHT` when the same transaction promotes a backoff that is already due |
| Activity heartbeat | Optional on the schedule command. Null means no deadline. `ORDER` sends null | None for `ORDER` | Same poller, error `HEARTBEAT_TIMEOUT` (`WorkflowExecutor.HEARTBEAT_TIMEOUT_ERROR`) | Same retry-or-final rule. The event type is still `ACTIVITY_TIMED_OUT` |
| Workflow task | `workflow.workflow-task.timeout-ms` | 10000 | `TimeoutPoller` | `WORKFLOW_TASK_TIMED_OUT` and `WORKFLOW_TASK_SCHEDULED` with `attempt + 1`. The execution stays open |
| Workflow-task retry backoff | `workflow.workflow-task.retry-initial-backoff-ms`, `workflow.workflow-task.retry-max-backoff-ms` | 1000 and 60000 | `WorkflowProjection.retryBackoff` | Attempt 1 has zero delay. Later attempts double the initial delay, capped at the max. `scheduleWorkflowTask` sets `workflow_task_dispatch_at` to `clock.instant()` plus that delay, and `workflow_task_deadline_at` to `dispatchAt` plus `workflow.workflow-task.timeout-ms` |
| Sticky schedule-to-start | `workflow.matching.sticky-schedule-to-start-ms` | 5000 | `TaskAttempts.routeOutstanding` when a publish or a republish runs | No event. Same attempt, normal queue, full history |
| Heartbeat reply wait | `workflow.heartbeat.timeout-ms` on the worker | 5000 | `ActivityHeartbeatClient.beat` | No history. Returns false so the activity continues |
| Query | `workflow.query.timeout-ms` | 3000 | `QueryDispatcher.ask` | Nothing appended. HTTP 504 `Gateway Timeout`. A publish failure is HTTP 503 |
| Shard lease | `workflow.shard.lease-ms` | 30000 | Compared with the engine clock in `holds` and `fence` | No history. Expired lease can be stolen; `epoch` increments |
| Lease renew interval | `workflow.shard.renew-interval-ms` | 10000 | `shard-lease-` thread | Extends `leased_until`. Does not increment `epoch`. A failed renew drops the local shard |
| Activity republish spacing | `workflow.dispatch.republish-after-ms` | 30000 | `RecoveryScanner` / `republishDueActivities` | No event. Same attempt and token |
| Recovery scan period | `workflow.recovery.interval-ms` | 2000 | `RecoveryScanner.scheduled` | Publishes only |
| Timeout scan period | `workflow.timeout.interval-ms` | 2000 | `TimeoutPoller.scheduled` | Writes the timeout transaction when a deadline is due |
| Timer scan period | `workflow.timer.interval-ms`, `workflow.timer.batch-size` | 1000 and 100 | `TimerPoller` | `TIMER_FIRED` once per due row the owner serves |
| Visibility scan | `workflow.visibility.interval-ms`, `workflow.visibility.batch-size` | 1000 and 100 | `VisibilityIndexer` on the `visibility-` thread | Upserts `workflow_visibility`. Does not append history and does not change `@Version` |

`TimeoutPoller` is not the durable timer. `TimerPoller` (`engine/src/main/java/com/workflowengine/runtime/TimerPoller.java`) reads `workflow_timer` where `fire_at` is at or before the engine clock, at most `batch-size` rows, and calls `WorkflowExecutor.fireTimer`. A due timer on an open execution appends `TIMER_FIRED`, deletes the row, and schedules a workflow task when none is outstanding, in that one transaction. A closed run, including `CONTINUED_AS_NEW`, deletes the row and appends nothing (`applyTimerFired`). A row whose `fire_at` is still ahead is left in place. A non-owner leaves the row. A restart of the owner fires a row that is still there and cannot fire a deleted row twice, because the delete commits with the event. `TimerSignalQueryTest.timerSurvivesRestartAndFiresOnce` is that test. When both `heartbeat_deadline_at` and `deadline_at` are due, `applyTimeouts` records `HEARTBEAT_TIMEOUT`, because it tests the heartbeat deadline first. `workflow.timer.enabled`, `workflow.timeout.enabled`, and `workflow.recovery.enabled` each default to true and each disable only that scan.

There is no `TIMED_OUT` value on `WorkflowStatus` or `StepStatus`. A start-to-close timeout is an event plus the error string `TIMED_OUT`. The workflow function then decides. For `ORDER`, a failed activity is caught and compensated, so the instance can end `COMPENSATED` rather than `FAILED`. `WorkflowTimeoutTest` asserts version 3 for the cases it fails closed at the first activity.

Workflow-task failure causes, recorded on `WORKFLOW_TASK_FAILED` and followed by a retry schedule, are `NON_DETERMINISTIC` and `BAD_COMMAND` (`CommandMatcher`), `UNSUPPORTED_VERSION` and `WORKER_FAILURE` (`WorkflowExecutor`). None of them close the execution.

## Exactly-once history, at-least-once activities

History append is exactly-once in the database sense. One transaction inserts the next `event_id` values under the instance row lock and the shard fence. The primary key rejects a duplicate `(workflow_instance_id, event_id)`. A second delivery of the same completion does not insert a second event, because the token row is deleted in the transaction that inserted the first event. A command that disagrees with recorded history inserts `WORKFLOW_TASK_FAILED` and a retry, and does not insert the commands. Replaying the worker is how the engine checks the command list. It is not a second writer of history.

Activity execution is at-least-once. The window is explicit in `ActivityIdempotencyStore`: a crash during `execute`, before `record` commits, runs the activity again. Two listener threads can both miss the lookup and both execute. The primary key keeps one row, and the loser publishes the winner. Side effects that escaped that window (a payment captured, a message sent) can happen twice. The engine does not pretend Kafka transactions close that window. `acks: all` means the broker has the record. It does not mean the activity ran once.

The bridge is the worker table, keyed by `(workflow_id, step_name, attempt)`, plus the engine token, keyed by the attempt in `task_attempt` (`UNIQUE (workflow_instance_id, kind, scheduled_event_id, attempt)`). The worker collapses redelivery of one attempt into one stored result. The engine collapses redelivery of one result into one history event. A retry policy starts a new attempt with a new token and a new idempotency key. Intermediate attempts are rows in `activity_retry` (`IN_FLIGHT` or `WAITING`, `V15__cancel_heartbeat_retry.sql`). History records only the final `ACTIVITY_COMPLETED`, `ACTIVITY_FAILED`, or `ACTIVITY_TIMED_OUT`. A null `RetryPolicy` means one attempt, which is what `ORDER` sends, so the version counts stay 11, 3, and 11.

Positional command matching is the other half of exactly-once history. The worker returns every command from the first event. Command `i` must match recorded command event `i`: type, activity name, timer id and duration, marker change id and version, child type and child id. Heartbeat timeout, retry policy, timer fire time, and input JSON are not compared. Only the extension is appended. That is how a redelivered workflow-task completion that already committed becomes a match with an empty extension, or a token miss, instead of a second copy of `ACTIVITY_SCHEDULED`.

```mermaid
flowchart TD
  task[Activity task delivered]
  stored{activity_completion row for this attempt?}
  task --> stored
  stored -->|yes| republish[Publish the stored result. Do not execute]
  stored -->|no| run[Execute. At least once until record commits]
  run --> record[Commit activity_completion]
  record --> send[Publish activity.results]
  send --> token{task_attempt token still live?}
  token -->|no| drop[Engine appends nothing]
  token -->|yes| hist[One transaction appends one final event and consumes the token]
```

Heartbeats are not part of this bridge. They update `activity_retry.last_heartbeat_at`, `heartbeat_details`, and the step's `heartbeat_deadline_at`. They are not `workflow_event` rows. A missed heartbeat is a timeout of the attempt, not a history event of its own until the attempt is final.

## How the pieces fit

`RecoveryScanner` repairs "committed but maybe never published." `TimeoutPoller` repairs "published but not answered before the engine clock." `TimerPoller` repairs "a durable timer whose `fire_at` has passed," including across a restart. `ShardOwnership` repairs "two processes must not both append." `ActivityIdempotencyStore` repairs "the activity already finished, publish the same result." `TaskAttempts` repairs "this completion is not the live attempt."

None of them run inside the activity call. The pollers share one `schedule-` thread and do not sleep for a fire time. The lease renewer is its own thread so a slow scan cannot expire a lease by accident. The visibility indexer is a third thread (`visibility-`) and only drains `visibility_task` rows for shards this process holds.

A useful mental picture, close to Temporal: the history service appends under a shard lock; the matching layer hands out tasks with a token; the worker is an at-least-once executor with its own idempotency; a timeout task is just another append. Temporal uses a transfer-task queue and a timer queue inside the history shard, and a separate matching service. This project uses tables (`workflow_timer`, `task_attempt`, `activity_retry`, `visibility_task`) and in-process pollers, and it refuses XA and a second history. The crash rule is the same one Temporal cares about: after the process dies, the history that committed is the history, and anything that was only in memory is derived again from that history.

## How the tests prove it

Tests use JUnit Jupiter, AssertJ, and Testcontainers 2. Engine recovery tests start `PostgreSQLContainer("postgres:16")` and `KafkaContainer`. The worker idempotency test uses `PostgreSQLContainer("postgres:16")` and `KafkaContainer("apache/kafka-native:3.8.1")`. They do not mock Postgres. State-machine tests assert committed rows.

| Test | What it holds still |
|---|---|
| `WorkflowDurabilityTest.committedRunningIsVisibleAndResumesAfterRestart` | A second JDBC connection sees `RUNNING` before the activity returns. A new engine context republishes that attempt. The saga still finishes at attempt 1 |
| `WorkflowRecoveryTest.lostWorkflowTaskIsRepublishedFromHistoryAfterRestart` | A workflow task lost before publish is recovered from history by a restarted engine |
| `WorkflowRecoveryTest.failedWorkflowIsNotRetriedAfterRestart` | `FAILED` is not selected |
| `WorkflowTimeoutTest.overdueActivityFailsTheWorkflowAndLateSuccessIsDiscarded` | `AdjustableClock` moves past `deadline_at`. Late success does not overwrite. Version 3 in the first-activity case |
| `WorkflowTimeoutTest.expiredLeftoverIsNotReinvokedAfterRestart` | A restarted process past the deadline does not invoke again |
| `WorkflowTimeoutTest.unansweredWorkflowTaskTimesOutAndIsRetriedWithTheNextAttempt` | Attempt 2 is scheduled (`version` 1 after that transaction). The run then completes at `version` 12, one above the happy path, because the timeout was an extra append. The late answer of attempt 1 appends nothing |
| `ActivityIdempotencyTest.secondDeliveryPublishesTheStoredResultWithoutExecuting` | Redelivery does not increment the stub counter |
| `ActivityIdempotencyTest.restartedWorkerReplaysTheStoredResult` | A new worker process against the same worker database republishes the stored result |
| `WorkflowTaskTest.forgedAndStaleTokenAppendNoEvent` | An unknown token appends nothing |
| `WorkflowTaskTest.staleCompletionsAndDuplicateResultsAreDiscarded` | A duplicate result appends nothing |
| `TaskMatchingTest.stickyTimeoutFallsBackToFullHistoryOnTheNormalQueue` | Sticky schedule-to-start redirect appends nothing and still ends at version 11 |
| `TimerSignalQueryTest.timerSurvivesRestartAndFiresOnce` | A `workflow_timer` row fires once on the owner after a new engine context |
| `TimerSignalQueryTest.queryWithNoWorkerTimesOut` | No query worker yields HTTP 504 inside `workflow.query.timeout-ms` |
| `ShardOwnershipTest` | Two engine contexts, one Postgres. `eachShardHasOneOwnerAndOnlyThatOwnerAppends`, `staleEpochAppendsNothing`, `crashedOwnerLosesShardsAfterLeaseExpiryAndSurvivorFinishes`, `gracefulShutdownReleasesShardsImmediately`, `nonOwnerAppendsNothingOnLaterPaths` |
| `Phase23LifecycleTest` | Cancel compensates to `CANCELED`. Terminate discards a late result. A missed heartbeat becomes `HEARTBEAT_TIMEOUT`. A `WAITING` retry survives a new engine context. `retryPolicyRecordsOnlyTheFinalAttempt` writes one `ACTIVITY_COMPLETED` at attempt 3 |
| `ChildWorkflowTest.restartAfterChildStartDoesNotDuplicateTheChild` | A restart after the child exists leaves one child, because the child admit committed in the parent's transaction |
| `SystemIntegrationTest` | Engine and worker contexts together against Testcontainers Postgres and Kafka |
| `WorkflowExecutorPackageTest` | Bytecode of `runtime` and `history` does not reference the worker module or `workflow-sdk` |

`WorkflowDurabilityTest` opens the second connection itself (`assertSecondConnectionSeesRunning`). Shard and lifecycle tests build a second `ConfigurableApplicationContext` on the same JDBC URL rather than a second Compose replica. `docker-compose.yml` runs one `engine` service and does not set `replicas`.

The clock rule is uniform. `AdjustableClock` is the `Clock` bean. Moving it makes `TimeoutPoller`, `TimerPoller`, `RecoveryScanner`, and `ShardOwnership` observe the new instant on their next pass. The passes are short (`interval-ms` of 1000 or 2000) and tests also call the scan methods or wait until the row changes. They do not sleep for five minutes to prove `OrderWorkflow.ACTIVITY_TIMEOUT`.
