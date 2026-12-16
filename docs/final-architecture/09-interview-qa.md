# 9. Interview questions

These are questions a backend interviewer asks about this repository, with answers that name the classes and tables. Read [01-overview.md](01-overview.md) first if you have not run the system, then [07-failure-and-recovery.md](07-failure-and-recovery.md) and [08-decisions.md](08-decisions.md). A short answer that cites a class is better than a long answer that cites Temporal from memory and hopes the code matches.

Each question has one follow-up. The follow-up is what the interviewer asks when the first answer was tidy.

## System design overview

### 1. Walk me through what happens when a client starts an ORDER.

**Answer.** `POST /api/v1/workflows` hits `WorkflowController`, then `StartWorkflowService.start`. The admit transaction fences `shard_lease`, inserts `workflow_instance` as `PENDING` at `version` 0, inserts five `PENDING` steps, and persists `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED` (attempt 1) plus a `task_attempt` token. HTTP 201 returns that snapshot. `WorkflowDispatcher` then runs `WorkflowExecutor.run` on a `workflow-` thread, which publishes `workflow.tasks.order-workflows` after commit. The worker's `WorkflowRuntime.decide` replays `OrderWorkflowImpl` and returns commands. `CommandMatcher` accepts them. The completion transaction appends `WORKFLOW_TASK_COMPLETED` and `ACTIVITY_SCHEDULED`, and the engine publishes `activity.tasks.order-activities`. Each activity result comes back on `activity.results` and schedules the next workflow task. The happy path ends `COMPLETED` at `version` 11.

**Follow-up.** Why is the 201 body not reloaded from the database? **Answer.** A fast worker can move the row before the response is written. The contract is the admit snapshot. Clients poll `GET`.

### 2. What is the source of truth?

**Answer.** `workflow_event`, appended only by `WorkflowHistory.append` and `persist`. `workflow_instance` and `workflow_step` are the projection `WorkflowProjection` updates in that same transaction. Kafka is transport. `GET` by id reads the projection. `GET /api/v1/workflows` reads `workflow_visibility`, which can lag.

**Follow-up.** Can the runtime role delete history? **Answer.** Yes. `engine-privileges.sql` grants `UPDATE` and `DELETE`. Append-only is what the Java does. `V14` only revokes `workflow_runtime` on `flyway_schema_history`.

### 3. How is this different from Temporal?

**Answer.** Same ideas: append-only history, deterministic replay, task tokens, sticky workers, server-side retries, cooperative cancel, shard fencing. Different shape: one engine process is frontend and history, Kafka topics are the task queues, timers and retries are Postgres tables plus pollers, a child stays on the parent's shard, and parent close policy is abandon only. Namespaces, archival, a matching service, and mTLS are design-only in `docs/production.md`.

**Follow-up.** What did you refuse that Temporal has? **Answer.** XA, Kafka as the history, a transfer-task outbox for children, and `replicas` above 1 in Compose.

### 4. What does a workflow task represent?

**Answer.** A turn of the decision loop. History records `WORKFLOW_TASK_SCHEDULED`. The worker returns every command from the start of the history it was given. The engine appends only the new suffix, or `WORKFLOW_TASK_FAILED` and a retry. At most one workflow task is outstanding. Identity is the scheduled event id, the attempt, and the task token.

**Follow-up.** Why does the worker send commands it already sent? **Answer.** So `CommandMatcher` can prove the replay reproduced history. Trusting a suffix with no prefix is how a non-deterministic deploy corrupts the log.

### 5. Why is the engine forbidden from depending on the SDK?

**Answer.** The engine records history and matches commands. The worker runs workflow code. If the engine called `OrderWorkflowImpl`, a replay bug and a history bug would ship in one process, and the engine could not stay free of workflow threads. `WorkflowExecutorPackageTest` rejects bytecode in `runtime` and `history` that references `com.workflowengine.worker`, `com.workflowengine.sdk`, or `activity/stub`.

**Follow-up.** Where do the five step names live, then? **Answer.** `OrderWorkflowDefinition.steps` inserts the five rows at admit. `OrderWorkflowImpl` schedules those names. `CommandMatcher` does not read the definition. `WorkflowProjection.scheduleActivity` inserts a step when `ACTIVITY_SCHEDULED` names one that is not already there, then marks it `RUNNING`. Compensation activities arrive that way.

### 6. What are the modules?

**Answer.** `engine-api` (JDK only: statuses, history records, commands), `workflow-sdk` (replay), `worker` (Kafka consumer, `OrderWorkflowImpl`, stubs, its own Postgres), `engine` (HTTP, history, matching, leases). Maven group `com.workflowengine`, version `0.1.0-SNAPSHOT`. Parent POM imports Spring Boot 4.1.x and is not `spring-boot-starter-parent`, so the API jar stays plain.

**Follow-up.** Why JSON `String` fields in `engine-api`? **Answer.** So the API module does not depend on Jackson. Spring Kafka serializes the records in the engine and the worker.

### 7. Explain admit-then-run in one minute.

**Answer.** The request thread commits `PENDING` and returns. Only the insert winner calls `WorkflowDispatcher.submit`. A duplicate `idempotencyKey` (`uq_workflow_instance_idempotency_key`) returns the existing row and does not submit. There is no `?wait=`. Activities run later, with no engine transaction open. That split is why a crash during POST after commit still has an id, and a crash during the activity leaves `RUNNING` visible to a second connection (`WorkflowDurabilityTest`).

**Follow-up.** What if this process holds no shard? **Answer.** A new key throws `ShardNotOwnedException` (HTTP 503). An existing key is still returned.

### 8. Why are the terminal versions 11, 3, and 11?

**Answer.** `@Version` rises once per append transaction, not once per event. Happy-path `ORDER` takes 11 such transactions. `failAt=CREATE_ORDER` ends `FAILED` at 3 (`TaskMatchingTest.failAtCreateOrderEndsFailedAtVersion3`). `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at 11 (`failAtProcessPaymentEndsCompensatedAtVersion11`). `ORDER` sends no retry policy and no heartbeat timeout, and `OrderWorkflowImpl` does not call `getVersion`, so those counts stay put. A workflow-task timeout adds a transaction: `WorkflowTimeoutTest.unansweredWorkflowTaskTimesOutAndIsRetriedWithTheNextAttempt` completes at version 12.

**Follow-up.** The architecture doc still says terminal version 10. **Answer.** That table is the Phase 1–13 step machine. Phase 14 replaced it with workflow-task transactions. The tests are the current numbers.

## Consistency and correctness

### 9. Why is every transition its own transaction?

**Answer.** One transaction around admit and all activities rolls back `RUNNING` on a crash and lies about what was in flight. `WorkflowExecutor` uses a `TransactionTemplate` per completion, result, timeout, signal, cancel, terminate, and timer fire. Publish happens after `tx.execute` returns. `Activity.execute` is in the worker, outside that transaction.

**Follow-up.** Can one transaction insert several events? **Answer.** Yes. A matched workflow task appends `WORKFLOW_TASK_COMPLETED` and each new command before commit. `version` still rises by one (`committedVersion`).

### 10. What is locked, and in what order?

**Answer.** `ShardOwnership.fence` locks `shard_lease` first (`PESSIMISTIC_WRITE`). `owner_id` must be this process, `epoch` must equal the local epoch, and `leased_until` must be after the engine clock. Then `lockOpen` or `lockForDecision` locks `workflow_instance`. A child close locks the smaller UUID first so parent and child cannot deadlock. They share the parent's shard, so one fence covers both. The class javadoc also says "locks the instance first." The method order is fence, then instance.

**Follow-up.** What if the fence fails? **Answer.** `ShardNotOwnedException` rolls the transaction back. Zero events, no new token, no `visibility_task`.

### 11. What is `@Version` for, if you already have a lock and an epoch?

**Answer.** The lock stops concurrent writers. The epoch stops a stale owner. `@Version` counts committed append transactions and is what GET returns. It is not the fence. Heartbeats, sticky redirects, and retry waits do not change it, because they do not append. `VisibilityTaskWriter` inserts in `beforeCommit` with a client UUID so it does not flush the dirty instance an extra time.

**Follow-up.** What does version 0 mean? **Answer.** The admit insert. The first two events are written with the row, so admission is not version 1. The first workflow-task completion moves `PENDING` to `RUNNING` and is the first bump. A timer-only run is `RUNNING` at version 1 (`TimerSignalQueryTest.firstWorkflowTaskWithoutAnActivityMarksTheInstanceRunning`).

### 12. Where is exactly-once, and where is at-least-once?

**Answer.** History append is exactly-once: one transaction, primary key `(workflow_instance_id, event_id)`, token consumed in that transaction. Activity execution is at-least-once: a crash before `ActivityIdempotencyStore.record` commits runs `execute` again. The worker table `activity_completion`, key `(workflow_id, step_name, attempt)`, collapses redelivery after `record`. The engine token collapses redelivery of the result. `acks: all` means the broker has the record. It does not mean the activity ran once.

**Follow-up.** Does server-side retry change that? **Answer.** Each attempt is a new token and a new idempotency key. History stores only the final attempt. Intermediate tries are `activity_retry` (`IN_FLIGHT` or `WAITING`).

### 13. How does command matching decide?

**Answer.** `CommandMatcher.match` compares command `i` to recorded command event `i`. It checks type, activity name, timer id and duration, marker change id and version, and child type and id. It does not check `fire_at`, heartbeat timeout, retry policy, or input JSON. A mismatch, a short list, or a null command in the recorded prefix is `NON_DETERMINISTIC`. A null command in the extension, a duplicate name, or a command after a close is `BAD_COMMAND`. The task fails with `WORKFLOW_TASK_FAILED` and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`. The commands are not appended. The execution stays open.

**Follow-up.** Why ignore input JSON? **Answer.** JSONB can rewrite whitespace. Comparing bytes would fail a replay that produced the same value.

### 14. How do you stop two engines from forking history?

**Answer.** `shard_lease.epoch` increments on acquire, steal, and release. Renewal does not increment it. Every append calls `fence`. A stale epoch appends nothing. Each process uses its own Kafka group (`workflow-engine-<ownerId>`), so both see every result, and the non-owner acknowledges without writing. `ShardOwnershipTest.eachShardHasOneOwnerAndOnlyThatOwnerAppends` runs two contexts on one Postgres.

**Follow-up.** Why not let the Kafka partition owner be the shard owner? **Answer.** Partition assignment and the lease can disagree. A result for a shard you hold might be assigned to the other consumer. The fence is the rule. The group is just how every process observes the carrier.

## Failure handling

### 15. The engine commits a workflow task and dies before publish. What is on disk, and what happens next?

**Answer.** The events and the `task_attempt` row are committed. The in-memory `publishedWorkflowTasks` map is empty after restart. `RecoveryScanner` loads `PENDING`, `RUNNING`, and `COMPENSATING` on shards it holds, finds the outstanding `WORKFLOW_TASK_SCHEDULED`, and `WorkflowDispatcher.submit`s. `run` publishes and appends nothing. `WorkflowRecoveryTest.lostWorkflowTaskIsRepublishedFromHistoryAfterRestart` builds a new engine context on the same database.

**Follow-up.** What does the scanner skip? **Answer.** No workflow-task event in history (`reason=no_workflow_task_history`), a history/row mismatch, a terminal status, and a shard it does not own. A due `deadline_at` is `TimeoutPoller`'s write, not a republish.

### 16. The worker dies inside the activity, before the result row commits.

**Answer.** No `activity_completion` row. The step stays `RUNNING`, the token stays live, `deadline_at` is still in the future. When `next_attempt_at` is due, `RecoveryScanner` republishes the same attempt. The activity runs again. That is the at-least-once window `ActivityIdempotencyStore` documents. `next_attempt_at` is the engine clock plus `workflow.dispatch.republish-after-ms` (default 30000).

**Follow-up.** Is the activity thread interrupted on timeout? **Answer.** No. `TimeoutPoller` appends or schedules a retry and consumes the token. A late success is an unknown token and appends nothing (`WorkflowTimeoutTest.overdueActivityFailsTheWorkflowAndLateSuccessIsDiscarded`).

### 17. The worker commits `activity_completion` and dies before publish.

**Answer.** The next delivery of that `(workflowId, step, attempt)` hits `find` and publishes the stored result, including the token. `execute` is not called. `ActivityIdempotencyTest.restartedWorkerReplaysTheStoredResult` uses a new worker process and the same worker database. If the engine never sees that publish, it still has the step `RUNNING` and will republish the task. The worker then finds the row.

**Follow-up.** What if two listener threads both miss `find`? **Answer.** Both may `execute`. The primary key keeps one row. The loser of `DataIntegrityViolationException` reloads and publishes the winner.

### 18. A completion arrives with a stale token.

**Answer.** `TaskAttempts.find` returns empty, or the kind, attempt, or name disagrees. `applyActivityResult` and `applyWorkflowTaskCompletion` return without appending (`reason=token`). Timeout and terminate delete the token in the same transaction as the history write (`consumeActivity`, `consumeAll`). `WorkflowTaskTest.forgedAndStaleTokenAppendNoEvent`.

**Follow-up.** Does a cache-miss completion append? **Answer.** No. `cacheMiss()` calls `forceNormal` and republishes the same attempt on the normal queue with full history.

### 19. The owner loses the lease in the middle of an append.

**Answer.** `fence` throws. The transaction rolls back. `safeTick` clears every local epoch if a renew tick throws. `renewOne` drops one shard if that renew throws. Process death leaves the row until `leased_until` (`workflow.shard.lease-ms`, default 30000). Graceful `shutdown` clears `owner_id` and increments `epoch` immediately. `ShardOwnershipTest.staleEpochAppendsNothing` and `crashedOwnerLosesShardsAfterLeaseExpiryAndSurvivorFinishes` cover the two ends. Tests move `AdjustableClock`. They do not sleep for 30 seconds.

**Follow-up.** Can a process with the same `owner_id` adopt the live lease? **Answer.** No. `secondProcessWithTheSameOwnerIdDoesNotAdoptALiveEpoch`. It appends only after it acquires a new epoch.

### 20. What does clock skew do?

**Answer.** There is no skew check. Deadlines, `fire_at`, and `leased_until` are instants from each process's `Clock` (`Clock.systemUTC()` unless a test replaces it). A peer whose clock is ahead can steal a live lease. The steal increments `epoch`, so the old owner's next append fails the fence. The worker clock is not used for `fire_at`. `started_at` on a step is PostgreSQL `now()` and can disagree with the engine clock. The worker's `workflow.heartbeat.timeout-ms` (default 5000) is only how long it waits for a heartbeat reply.

**Follow-up.** Who wins if heartbeat and start-to-close are both due? **Answer.** `HEARTBEAT_TIMEOUT`. `applyTimeouts` tests `heartbeat_deadline_at` first. The event type is still `ACTIVITY_TIMED_OUT`.

### 21. Postgres is down. What does the client see, and what is left?

**Answer.** On the request thread, `CannotGetJdbcConnectionException`, `CannotCreateTransactionException`, and `DataAccessResourceFailureException` are HTTP 503 `Service Unavailable`. `ShardNotOwnedException` is the same status and is not an outage. The executor logs and stops. It does not mark the step `FAILED`. Listeners throw. `KafkaRecordErrorConfig` retries with the container's default backoff and then commits the offset. Repair after that is the scanner and the still-live token, not an infinite redelivery. A worker that cannot insert `activity_completion` has the same at-least-once window as a crash before `record`.

**Follow-up.** Is there an outbox that would have saved the publish? **Answer.** No table named outbox. `KafkaTaskPublisher` says so. The scanner is the relay for tasks that history still shows as outstanding.

## Scaling and sharding

### 22. How do you shard?

**Answer.** `workflow.shard.count` defaults to 16 and must be 1..4096. A new HTTP id is chosen so `Math.floorMod(id.hashCode(), count)` is a shard this process holds (`workflowIdOnHeldShard`, budget `count * 64`). The stored `shard_id` is the authority after insert. `shard_lease` is one row per shard. `workflow.shard.prefer` blank means every shard, which is the YAML default. Two processes need disjoint ranges or they both try to take every shard. A missing non-preferred row waits one lease period so a simultaneous start does not double-grab.

**Follow-up.** Can you change the count later? **Answer.** `V13__shard_ownership.sql` says no for a database that already has executions. Existing rows were backfilled to shard 0, which may not match the hash. The note says to drop the local volume.

### 23. Why does a child stay on the parent's shard?

**Answer.** `LinkedExecutions` inserts the child in the parent's transaction and copies `shard_id`. One transaction can fence one lease. A transfer task would allow the child's own hash and would leave a crash window where the parent recorded `CHILD_WORKFLOW_STARTED` and the child row does not exist. `ChildWorkflowTest.restartAfterChildStartDoesNotDuplicateTheChild` is the test. The cost is a hot parent pins its children and its continue-as-new runs.

**Follow-up.** When is the child's token minted? **Answer.** On the first publish, not in the parent's transaction. `mintWorkflow` flushes, and flushing the parent's dirty row would bump `@Version` twice.

### 24. What is sticky execution for, and what happens when that worker is gone?

**Answer.** `workflow_sticky` plus `StickyHistoryCache` (LRU, default 1000) send the next workflow task to `sticky-worker-1` with only the new events. The worker prepends the cached prefix and still calls `decide` from the first event of that combined list. The cache does not hold a thread. If the schedule-to-start deadline passes (`workflow.matching.sticky-schedule-to-start-ms`, default 5000) or the worker sets `cacheMiss()`, `forceNormal` republishes the same attempt on `order-workflows` with full history and appends nothing.

**Follow-up.** Does continue-as-new keep the sticky cache entry? **Answer.** No. Stickiness is keyed by run id and is not copied. A new run must not replay another run's prefix.

### 25. What does not scale inside one engine process?

**Answer.** One `schedule-` thread runs `RecoveryScanner`, `TimeoutPoller`, and `TimerPoller`. Timer batch size is 100 and the interval is 1000 ms. Visibility is a separate `visibility-` thread with the same batch and interval. The `workflow-` pool is core 4, max 8, queue 100. `WorkflowExecutor.run` on that pool publishes, and it can also call `routeOutstanding` and `promoteDue` (a due `WAITING` retry becomes `IN_FLIGHT` and a token is minted). It does not run workflow code. The lease renewer is `shard-lease-`. A shard with a huge parent plus every child is one lock. Kafka read amplification is one full copy of the result topics per engine, because groups contain the owner id.

**Follow-up.** What would you split first? **Answer.** The timer and timeout scans off the single scheduler thread, then static `prefer` ranges across processes. A matching service is a later split. I would not split history and the projection into different databases.

### 26. What breaks if history is 100 times longer?

**Answer.** Every workflow task re-runs `OrderWorkflowImpl` from event 1 on a pool of 8 `workflow-sdk-` threads. `ReplayDriver.REPLAY_DEADLINE_MS` is 60000. A function that does not finish is a worker failure, the task retries, and the execution stays open. Continue-as-new exists so a run can close and start an empty history (`LinkedExecutions.continueAsNew` deletes pending timers and does not copy signals). Sticky cache reduces bytes on the wire, not the replay from the start of the cached list.

**Follow-up.** What is the recorded ORDER history length? **Answer.** `worker/src/test/resources/replay/order-completed.json` has 24 events. Event 1 is `WORKFLOW_ADMITTED`. Events 4, 8, 12, 16, and 20 are the five `ACTIVITY_SCHEDULED` events. Event 24 is `WORKFLOW_COMPLETED`. `timeoutMillis` on those schedules is 300000.

## Kafka

### 27. Why is Kafka not the source of truth?

**Answer.** Consumers lag, a group can be reassigned, and compaction would drop the event you need to replay. `GET` must not depend on who is assigned the partition. `workflow_event` answers that. The architecture doc refuses Kafka-as-store in the refusals section. The code matches: listeners append through `WorkflowExecutor`, and a discarded record appends nothing.

**Follow-up.** Then what is `acks: all` buying? **Answer.** The producer future waits up to 10 seconds so a publish that returns has been accepted by the broker. The scanner still covers the crash before that wait finishes.

### 28. Why does every engine read every result?

**Answer.** `ShardOwnerEnvironmentPostProcessor` pins `workflow-engine-<owner>`, `workflow-engine-workflow-tasks-<owner>`, and `workflow-engine-heartbeats-<owner>`. The query-result group in YAML interpolates the same owner id. Ownership is the lease, not the assignment. A shared group would deliver a result to whichever process drew the partition, including one that must not append. The non-owner acks and returns.

**Follow-up.** What do worker groups look like? **Answer.** They are shared and stable: `workflow-worker-tasks`, `workflow-worker-workflow-tasks`, `workflow-worker-queries`, `workflow-worker-heartbeats`. They do not contain an owner id. One worker deployment competes for tasks. That is normal competing consumers.

### 29. What happens on redelivery?

**Answer.** A second activity result with a live token is applied once and the token is deleted. A second result after that appends nothing. A second activity task for a stored attempt republishes `activity_completion` and does not call the stub. A deserialization failure is not retried (`ErrorHandlingDeserializer` plus `DefaultErrorHandler` in `KafkaRecordErrorConfig`). Other listener failures use the container's default backoff and then the handler commits the offset. Do not describe redelivery as infinite.

**Follow-up.** A restarted engine with a new random owner id reads from `earliest`. Is that safe? **Answer.** Yes for history. Old completions fail the token check. A still-live token is applied once. Set a stable `workflow.shard.owner-id` if you want the group to resume offsets instead.

### 30. Name the topics.

**Answer.** Prefixes `workflow.tasks.`, `activity.tasks.`, and `workflow.queries.`. Fixed topics `workflow.task.results`, `activity.results`, `workflow.query.results`, `activity.heartbeats`, `activity.heartbeat.results`. `ORDER` queues are `order-workflows` and `order-activities` (`TaskQueueNames`). Sticky publishes to `workflow.tasks.sticky-worker-1`. Records are keyed by workflow id, except heartbeat requests and replies, which use the task token and do not log it.

**Follow-up.** Is there one topic per execution? **Answer.** No. One topic per queue name. Executions on `order-workflows` share a topic and are keyed so one execution stays in one partition.

## Postgres and schema

### 31. What is in the schema, at the level an interviewer cares about?

**Answer.** Engine Flyway is `V1` through `V15` with no `V8` and no `V10`. Current version is 15. Core tables: `workflow_instance`, `workflow_step`, `workflow_event` (PK `(workflow_instance_id, event_id)`, `event_id >= 1`), `task_attempt` (PK `token`), `workflow_sticky`, `workflow_timer`, `visibility_task`, `workflow_visibility`, `shard_lease`, `activity_retry`. Worker Flyway is a separate chain at version 3: `activity_completion`. Status checks include `CANCELED` and `TERMINATED` and keep `CONTINUED_AS_NEW`. There is no `TIMED_OUT` status.

**Follow-up.** What did `V14` change? **Answer.** It does not add a table. It revokes `workflow_runtime` on `flyway_schema_history` when that role exists.

### 32. Why is the projection not enough?

**Answer.** Replay needs the ordered events, including ones that do not move a step: markers, timers, signals, cancel requests. The projection is the poll API and the place `deadline_at`, the outstanding workflow task, and `cancel_requested` live so pollers do not fold history on every pass. Deciders receive events. `RecoveryScanner` treats a disagreement between history's outstanding task and the column as a skip, not as a vote for the column.

**Follow-up.** What does `WORKFLOW_TERMINATED` do to steps? **Answer.** `WorkflowProjection` sets the instance to `TERMINATED` and sets `RUNNING` steps to `FAILED` with error `TERMINATED`. The child is not one of those rows.

### 33. Why doesn't the engine chain step outputs?

**Answer.** Every activity gets `workflowInputJson` re-serialized from the instance `input_json`. `stepInputJson` is null. On `WORKFLOW_COMPLETED`, instance `output_json` is `event.payloadJson()`, the workflow return value. `OrderWorkflowImpl` returns the last activity result, so `ORDER` looks like the last step output. Other statuses leave it null. JSONB will not preserve the POST bytes, so tests must not compare the snapshot to the raw body. Chaining outputs would make the engine a data pipeline and would make replay depend on projection columns.

**Follow-up.** Where does compensation data live? **Answer.** In the workflow function. `OrderWorkflowImpl` catches the failure and schedules compensate activities. The engine records those commands. It does not know what a refund means.

### 34. How does the list stay correct enough?

**Answer.** `VisibilityTaskWriter.enqueue` keeps one pending snapshot per workflow id, and `beforeCommit` inserts that row with `shard_id`. Several events in one transaction for the same id become one task. A child start or continue-as-new inserts two, one for each run. `VisibilityIndexer` upserts `workflow_visibility` only for shards it holds. An older `event_id` does not overwrite a newer row. There is no high-water mark that would skip a late task. `pageSize` is 1..100, default 100. The list omits input, output, and the idempotency key. `close_time` is set for terminal statuses, including `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED`. `GET` by id does not read this table.

**Follow-up.** Can the list and GET disagree? **Answer.** Yes, for about an indexer interval (`workflow.visibility.interval-ms`, default 1000), and longer when the indexer is behind. That is the same lag Temporal's visibility store has. Point GET is the projection.

## Determinism and replay

### 35. Why re-run the function instead of storing the call stack?

**Answer.** The stack dies with the process. `WorkflowRuntime.decide` starts a new instance of the workflow class on a `workflow-sdk-` thread, feeds it history, and parks at the first command that is not recorded yet. The thread returns to a pool of 8 before `decide` returns. `StickyHistoryCache` stores events only. The contract on `Workflow` says `currentTimeMillis`, `Instant.now`, `Random`, `UUID.randomUUID`, and I/O are non-deterministic. The SDK does not block those calls. `CommandMatcher` rejects the command list if it changed. `ReplayDriver` may call `System.nanoTime` on the caller thread to enforce a 60-second deadline. That is not the workflow clock.

**Follow-up.** What fails the task versus what closes the execution? **Answer.** `WORKER_FAILURE`, `NON_DETERMINISTIC`, `BAD_COMMAND`, and `UNSUPPORTED_VERSION` fail the task and schedule another. `COMPLETE_WORKFLOW`, `FAIL_WORKFLOW`, `CANCEL_WORKFLOW`, and `CONTINUE_AS_NEW` close it. `ActivityFailure` and `ChildWorkflowFailure` are data the function may catch.

### 36. How do version markers let you change the code?

**Answer.** `Workflow.getVersion` records `MARKER_RECORDED` only when it is extending history, and it stores `maxSupported`. The change id is `step_name`. The version is `attempt`. Replaying history from before the call returns `DEFAULT_VERSION` (`-1`) and emits no command, so later commands stay aligned. A recorded version outside `[minSupported, maxSupported]` fails the task with `UNSUPPORTED_VERSION` and leaves the execution open. `Workflow.patched` is `getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION`. The first execution records version 1. Older history returns false and records nothing. `OrderChange.CHANGE_ID` is `order-notify-before-ship`. The deployed `OrderWorkflowImpl` does not call `getVersion`.

**Follow-up.** Why doesn't the marker add a version bump of its own? **Answer.** It is appended in the same workflow-task completion as the commands around it. One transaction, one `@Version` increment.

### 37. What must a query handler not do?

**Answer.** Call `Workflow`. `ReplaySession` fails that query with `QUERY_MUTATION`. `QueryWorkflowService` turns a failed query into HTTP 500, and `UNKNOWN_QUERY` into 404. The query publishes full history, waits `workflow.query.timeout-ms` (default 3000), appends nothing, and takes no lease. No worker is HTTP 504. A publish failure is 503.

**Follow-up.** Can I query a parent that is waiting on a child? **Answer.** Yes. `ChildWorkflowTest.queryOfParentWithRunningChildAppendsNothing`. The replay answers from history. The event count does not change.

### 38. What does continue-as-new actually reset?

**Answer.** It closes the run as `CONTINUED_AS_NEW` and admits a new run id on the same shard in that transaction. The new history is empty aside from admit and the first workflow task. `lineage_id` ties the chain. Pending timers are deleted and not copied. Signals stay on the closed run. Stickiness is not copied. `GET` of the old id returns the old run and `continuedWorkflowId`. Cancel of the closed run is 409. The current run is addressed by its own id (`ChildWorkflowTest.continuedRunRejectsCancelAndTheCurrentRunIsAddressedByItsOwnId`).

**Follow-up.** Why is `ContinueAsNew` an `Error`? **Answer.** So it is not caught by a `catch (Exception)` in workflow code. `CanceledFailure` is a `RuntimeException` the function is supposed to catch. `UnsupportedWorkflowVersion` is also an `Error`, and it fails the task instead of closing the run.

## SDK and activities

### 39. What does the workflow author call?

**Answer.** `Workflow.newActivityStub`, `sleep`, `await`, `getVersion`, `patched`, `executeChild`, `continueAsNew`, `runDetached`, `isCancelRequested`. Activities use `@ActivityInterface` and `@ActivityMethod`. Signals use `@SignalMethod`. Queries use `@QueryMethod`. The workflow type uses `@WorkflowInterface` and `@WorkflowMethod`. `Workflow.sleep` becomes `START_TIMER` and parks until `TIMER_FIRED`. `await` parks with no command. Signal methods run at yield points in history order.

**Follow-up.** Why is the activity timeout on the command and not a config key? **Answer.** Each schedule carries `startToCloseTimeout`. `ORDER` uses `OrderWorkflow.ACTIVITY_TIMEOUT`, five minutes. The engine stamps `deadline_at` from its clock. A global key would hide a per-activity choice and would not be in history for the matcher to ignore or keep.

### 40. How do heartbeats and retries stay out of history?

**Answer.** Heartbeats update `activity_retry` (`last_heartbeat_at`, `heartbeat_details`) and `heartbeat_deadline_at`. Retries move that row between `IN_FLIGHT` and `WAITING`. `finish` deletes the row when the final event is appended. A null `RetryPolicy` is one attempt. `maximumAttempts` of 0 means no cap. Non-retryable types stop immediately. `Phase23LifecycleTest.retryPolicyRecordsOnlyTheFinalAttempt` expects one `ACTIVITY_COMPLETED` with attempt 3 and no `ACTIVITY_FAILED`. `ORDER` sends neither a policy nor a heartbeat timeout, which is why versions stay 11, 3, and 11.

**Follow-up.** Where is the backoff computed? **Answer.** `ActivityRetries.backoffMillis` from the policy stored on the row: initial interval, then multiply by `backoffCoefficient` (at least 1), cap at `maximumIntervalMillis`. The engine clock says when `next_attempt_at` is due. Workflow-task retries are a different clock: `WorkflowProjection.retryBackoff`, initial `workflow.workflow-task.retry-initial-backoff-ms` (1000), cap 60000, doubled per attempt. `scheduleWorkflowTask` adds that delay to `clock.instant()` to set `workflow_task_dispatch_at`, then adds `workflow.workflow-task.timeout-ms` to get the deadline. Attempt 1 has zero delay.

### 41. What does the worker do with an unknown activity?

**Answer.** `WorkerActivityInvoker` returns `UNKNOWN_ACTIVITY:` plus the step name. A thrown exception becomes `ACTIVITY_EXCEPTION:` plus the class name. Neither is thrown to `TaskListener`, so the message is a normal result. The engine appends `ACTIVITY_FAILED` if the token is live. `failAt` is honored only when the worker profile includes `test`. Unknown `failAt` succeeds every stub.

**Follow-up.** Why are stubs not business services? **Answer.** The engine must not own orders, inventory, or payments. The stubs exist so the state machine can be tested. A real payment activity would live behind the same `Activity` port and would have to be idempotent on `(workflowId, step, attempt)` itself if it can run twice.

## API design

### 42. What are the success codes?

**Answer.** `POST /api/v1/workflows` is 201 with `Location` when created, 200 when the idempotency key exists. `GET` by id and `GET` of the list are 200. Signal is 202. Cancel is 202 the first time and 200 when a cancel is already pending. Terminate is 202. Query is 200 with `{"result":...}`. Closed signal, cancel, or terminate is 409 when the owner sees it. Unknown id is 404. Non-owner append is 503. Query timeout is 504. Query publish failure is 503.

**Follow-up.** What does the error body look like? **Answer.** `ErrorResponse` is `{"error":"<phrase>"}`: `Bad Request`, `Unauthorized`, `Not Found`, `Conflict`, `Payload Too Large`, `Service Unavailable`, `Gateway Timeout`, `Internal Server Error`. No SQL and no stack. `Forbidden` is implemented on `ApiKeyAuthFilter.writeDenial` and is not what the filter sends today.

### 43. Why is the idempotency key required, and why is there no get-by-key?

**Answer.** A crash after admit and before the client stores the id is recoverable only if the client can POST the same key. The key is 1..128 characters. The list API does not return it, and there is no lookup route, so the key cannot be optional. Temporal folds this into the workflow id inside a namespace. This API generates the UUID and keeps the key beside it.

**Follow-up.** Two concurrent POSTs with the same key? **Answer.** One insert wins and submits the executor once. The other catches the unique violation, reloads, and returns 200. `WorkflowDispatcher`'s inflight set is a same-process guard. The unique index is the real one.

### 44. Cancel versus terminate, as the caller sees it.

**Answer.** Cancel appends `WORKFLOW_CANCEL_REQUESTED` and waits for the workflow to throw `CanceledFailure` and close with `WORKFLOW_CANCELED`. `OrderWorkflowImpl` compensates inside `runDetached` and ends `CANCELED`. Terminate appends `WORKFLOW_TERMINATED` immediately, deletes timers and `activity_retry` rows, and does not run the function. Both abandon a running child. Both are 409 on `CONTINUED_AS_NEW` when the owner handles that id. `Phase23LifecycleTest.cancelRunsCompensationAndIsIdempotent` checks the second cancel is 200 and appends nothing.

**Follow-up.** Why is the spelling `CANCELED`? **Answer.** One L, in the enum, the check constraint, and the event name. The project picked it before the status existed and kept it.

### 45. Why is an anonymous oversized body 401 and not 413?

**Answer.** `ApiKeyAuthFilter` is `HIGHEST_PRECEDENCE`. `BodySizeFilter` is `HIGHEST_PRECEDENCE + 1` and caps POST, PUT, and PATCH under `/api/` at 65536 bytes. Auth runs first. A caller with a valid key and 65537 bytes gets 413 `Payload Too Large`. Exactly 65536 is allowed (`BodySizeFilterTest`).

**Follow-up.** What is open without a key? **Answer.** `/actuator/health`. `/scalar` and `/v3/api-docs` are also outside the `/api/v1` prefix. `WorkflowApiTest.actuatorExposesHealthOnly` expects `/actuator/env` and `/actuator/heapdump` to be 404.

## Security

### 46. Why API keys and not JWT or mTLS?

**Answer.** Phase 22 needed a credential with no identity provider. `workflow.auth.api-keys` has no default. Empty configuration throws at startup. Comparison hashes the presented token with SHA-256 and uses `MessageDigest.isEqual` across the digests, so it does not return on the first mismatched byte of the raw token. Keys are full access. There is no expiry, no namespace, and no per-route role. JWT is the revisit when an issuer exists. mTLS to the engine is not configured. TLS stops at Caddy.

**Follow-up.** Is SHA-256 a password hash? **Answer.** No. It is unsalted and fast. It avoids a short-circuit string compare. It is not a reason to store the keys in a place an attacker can read. Do not log them. Actuator `env` would, which is why it stays off.

### 47. What does TLS actually cover?

**Answer.** `docker/caddy/Caddyfile` terminates TLS on `:8443` and proxies to `engine:8080`. Compose publishes `127.0.0.1:8443:8443` and does not publish 8080. The hop from Caddy to the engine is HTTP on the Compose network. Kafka listeners are `PLAINTEXT` (`:9092` on the host, `:19092` inside Compose). Certificates come from `scripts/generate-dev-certs.sh` and are gitignored. Host `mvn spring-boot:run` is HTTP on 8080. That is a development path.

**Follow-up.** What can someone who can publish to Kafka do? **Answer.** A completion that names the live task token is applied. The fence and the token stop random records. They do not stop a holder of the token. The token is the capability. That is why it is not logged at INFO, and why SASL is the design in `docs/production.md` and not the Compose file.

### 48. What do the database roles actually prevent?

**Answer.** `workflow_runtime` and `worker_runtime` have DML, not `CREATE`. Flyway uses `workflow_migrator` and `worker_migrator` when `SPRING_FLYWAY_USER` is set. The bootstrap user `postgres` is not in `application.yml`. `RuntimeRolePrivilegeTest` checks the engine role cannot `CREATE TABLE`. The runtime role can still `UPDATE` `workflow_event`. Say that. The honest hardening is to revoke `UPDATE` and `DELETE` on that table once a test shows the engine never needs them.

**Follow-up.** Why can tests migrate as the datasource user? **Answer.** `application.yml` leaves Flyway user unset so Testcontainers, which creates its own database, can migrate. Compose sets `SPRING_FLYWAY_USER`. Do not export that in a shell that then runs `mvn test`.

## Testing

### 49. How do the tests prove a crash without killing the machine?

**Answer.** Testcontainers Postgres 16 and Kafka. A second JDBC connection reads `RUNNING` while the activity is blocked (`WorkflowDurabilityTest`). A new `ConfigurableApplicationContext` on the same URL is the "restart" (`WorkflowRecoveryTest`, `TimerSignalQueryTest.timerSurvivesRestartAndFiresOnce`, `Phase23LifecycleTest.retryScheduleSurvivesRestart`). Two contexts are two engines (`ShardOwnershipTest`). `AdjustableClock` moves the engine `Clock`. Nothing sleeps for a five-minute activity timeout.

**Follow-up.** Which test proves the worker idempotency store across processes? **Answer.** `ActivityIdempotencyTest.restartedWorkerReplaysTheStoredResult`, with `KafkaContainer("apache/kafka-native:3.8.1")` and `PostgreSQLContainer("postgres:16")`.

### 50. What does the package test protect?

**Answer.** `WorkflowExecutorPackageTest` reads bytecode. `runtime` and `history` must not reference the worker, the SDK, or stubs. That keeps the "engine does not run workflow code" rule from rotting when someone adds an import to make a test easier.

**Follow-up.** What replays a recorded file? **Answer.** `OrderWorkflowReplayTest` replays `worker/src/test/resources/replay/order-completed.json`. `WorkflowReplayer` throws `NonDeterministicWorkflowException` when the commands differ. The live worker uses `CommandMatcher` instead of that exception.

### 51. What is not covered by a test in CI, because there is no CI?

**Answer.** `docs/production.md` describes one `mvn test` job and says it is not implemented. Nothing in the repo runs the suite on a pull request. Compose TLS, SASL, and a second replica are also untested in that sense: `ShardOwnershipTest` covers two engines, and Caddy is not part of that test. Local green is the gate `AGENTS.md` names.

**Follow-up.** How are HTTP tests authenticated? **Answer.** `TestApiKeyEnvironmentPostProcessor` installs a key. Tests send `TestCredentials.AUTHORIZATION`. There is no `engine/src/test/resources/application.yml`, because a second file of that name would hide the Kafka serializer config.

## Operations and observability

### 52. How do you tell that a workflow is stuck?

**Answer.** `GET` the projection: status, `currentStep`, `version`, outstanding workflow task columns. Then read `workflow_event` ordered by `event_id`. Then look at `task_attempt`, `activity_retry`, and `workflow_timer` for the id. Logs are key=value with `workflowId`, `type`, `step`, `attempt`, `status`, `version`. They omit input JSON, signal payloads, query payloads, tokens, and the `Authorization` header. There is no trace and no metric. `/actuator/health` is the only actuator endpoint. The Compose engine healthcheck is a TCP connect to port 8080, not a check that this process holds its leases.

**Follow-up.** Is a lease you do not hold a health failure? **Answer.** `docs/production.md` says no. Another replica may hold it. Failing the process because `prefer` shards live elsewhere would drop a healthy owner.

### 53. What would you page on, if Phase 11 existed?

**Answer.** The design lists auth rejections by reason, appends by event type, renew failures, outstanding workflow tasks past deadline, and activity results discarded because the attempt was not `RUNNING`. None of those counters exist. Today you page on logs and on SQL. A health check that includes the datasource marks the process down when Postgres blips, which is what you want for admits.

**Follow-up.** Why not turn on `env`? **Answer.** It would print `workflow.auth.api-keys`.

## Trade-offs and "why not X?"

### 54. Why not just run Temporal?

**Answer.** The product decision, written in `docs/architecture.md`, is to build the clone. Using Temporal would answer none of the questions this repository is for: the transaction boundary, the matcher, the lease. The honest limitation is that a company that needs namespaces, multi-cluster, and a supported SDK should run Temporal. This tree is the design of those mechanisms, tested, and smaller.

**Follow-up.** What did you copy on purpose? **Answer.** `getVersion` with `DEFAULT_VERSION` -1, task tokens, sticky schedule-to-start, server-side retry that records the final attempt, cancel versus terminate, and an epoch that works like `rangeId`.

### 55. Why not Raft?

**Answer.** The log is already Postgres. A consensus group would elect a leader that then has to write the same rows. The lease plus `epoch` is the fence: a stale writer fails the row lock check inside the append transaction. The cost is failover latency of `lease-ms` (30 seconds) unless shutdown is graceful, and no automatic rebalance. Static `prefer` ranges are the membership plan. A controller is the revisit when the set of engines changes often.

**Follow-up.** Why is that safer than "last writer wins"? **Answer.** Last writer wins forks `event_id` or loses events. The fence makes the loser roll back. `ShardOwnershipTest.staleEpochAppendsNothing` includes the visibility task: a rejected fence leaves none past the last committed event.

### 56. Why not XA, and why not an outbox yet?

**Answer.** Payment and inventory will not join the engine's transaction. XA fails when a participant is down for an hour. The saga is compensation in `OrderWorkflowImpl`. An outbox would close the commit-to-publish window. The scanner already republishes outstanding tasks, which is the window that matters for scheduled work. An outbox does not make the activity exactly-once. That is the worker table plus an idempotent side effect.

**Follow-up.** Why was a transfer-task outbox rejected for children? **Answer.** It would split one crash rule into two transactions and two leases. `LinkedExecutions` keeps the parent event and the child insert in one local commit.

### 57. Why abandon children instead of terminating them?

**Answer.** There is no `ParentClosePolicy` type. Terminate of the parent is one fenced write and does not touch the child, even though the child shares the shard. The tests assert the child history gains no cancel and no terminate. Temporal's common default is the opposite. This repository chose abandon so Phase 23 did not become a fan-out. To stop the child, cancel or terminate the child's id.

**Follow-up.** What if the parent was only waiting on that child? **Answer.** Cancel still closes the parent when the cancel request is visible at that wait, and the child keeps running. A later child result is not appended to the closed parent.

### 58. Why not gRPC, Elasticsearch, or five microservices?

**Answer.** gRPC long-poll was Phase 12 and was withdrawn. Kafka was already the carrier. Elasticsearch would be a second visibility store before the Postgres index was the bottleneck. Five services on day one would have distributed a state machine that was not yet correct. Phase 8 (split business services) and Phase 9 (`SKIP LOCKED` multi-engine) are not planned. Phase 21 is the multi-engine design that shipped. One worker process owns the stubs.

**Follow-up.** Why is Spring Statemachine refused? **Answer.** It coordinates an in-memory machine. This system needs many rows, a crash, and `GET`. The machine is `WorkflowExecutor` plus the tables.

## What you would do next, and what breaks

### 59. What would you build next?

**Answer.** In the order the gaps hurt. Revoke `UPDATE` and `DELETE` on `workflow_event` for `workflow_runtime`, with the privilege test extended. Put `mvn test` in CI the way `docs/production.md` describes, without printing the environment. Run a second engine in a real deployment with disjoint `workflow.shard.prefer` ranges, still not `replicas: 2` in the laptop Compose file until that is the reviewed path. Then SASL on Kafka, because a live task token on a plaintext broker is a capability. Namespaces and retention after that, because they change the key and they delete data.

**Follow-up.** What would you not build next? **Answer.** A designer, a mesh, XA, or a second history. They do not fix a gap the code has.

### 60. What breaks at 100 times the load?

**Answer.** The `schedule-` thread and timer batch of 100 fall behind, so timers and timeouts fire late by whole poll intervals. The visibility batch falls behind, so the list lags by more than a second. One hot parent's shard serializes every child and every continue-as-new on one lock. Per-owner consumer groups copy every result to every engine. The `workflow-` pool (core 4, max 8, queue 100) runs `WorkflowExecutor.run`, which publishes and does not run workflow functions, so it is not the first cliff. The worker pool of 8 `workflow-sdk-` threads is the cliff for decision latency once replay gets long. Postgres connections and `workflow_event` growth are the cliff after that, because nothing deletes history.

**Follow-up.** What does not break? **Answer.** The fence. A second engine with a disjoint `prefer` range appends only its shards. The correctness rule holds. The latency rule does not, until the pollers and the hot shard are split.

### 61. What are the honest limitations?

**Answer.** One tenant. History kept forever. No CI. No broker auth. TLS only at Caddy, and not on Kafka. DML grants that can rewrite events. No sandbox around workflow code. No `ParentClosePolicy` other than abandon. No cross-shard children. Queries need a worker and can 504. The list can lag. Failover waits for the lease unless shutdown is clean. Clock skew is handled by failing the old writer, not by detecting skew. `failAt` is a test backdoor. Stubs are not a business. Compose runs one engine. A company that needs Temporal's operational surface should run Temporal. This repository is the mechanisms, with tests, and with those gaps named.

**Follow-up.** Which limitation would you defend as a feature? **Answer.** Children on the parent's shard, and abandon. Both are crash-rule choices with tests, not forgotten features. The privilege grant on `workflow_event` is not one of those. That one is unfinished.

## Talk track

### Two minutes

This is a Temporal-style workflow engine in Java 21 and Spring Boot, with Postgres as the history and Kafka as the task carrier. A client POSTs an ORDER. The engine commits the execution as `PENDING` at version 0, with `WORKFLOW_ADMITTED` and a first workflow task, and returns 201. A worker replays `OrderWorkflowImpl` from the first event and returns commands. `CommandMatcher` appends only the new commands, under a shard lease fence and a row lock, one transaction per turn. Activities run in the worker, at least once, and the worker's own database remembers a finished attempt so a redelivery does not run it twice. The engine accepts the result once, because the task token is consumed in the append. Timeouts, timers, heartbeats, and retries are rows plus pollers on the engine clock. Cancel asks the workflow to compensate. Terminate closes the row immediately and abandons a running child. Two engines can run, and only the owner of `shard_lease.epoch` appends. Happy-path version is 11. The things Temporal has that this tree documents and does not run are namespaces, retention, CI, Kafka SASL, and a second Compose replica.

### Ten minutes

Start from the crash, not from the diagram. The question the first phases answered is: after the process dies, is the workflow still there, and is the story true? That is why admission commits before any activity, and why each later transition commits before the next publish. `WorkflowExecutor` does not hold a database transaction across Kafka. There is no XA, because a payment provider will not join one. Compensation lives in `OrderWorkflowImpl`.

History is `workflow_event`. The instance and the steps are a projection written in the same transaction, which is what `GET` returns. The list is a second table, `workflow_visibility`, filled by `VisibilityIndexer` from a `visibility_task` inserted in `beforeCommit`. It lags, on purpose, so the request thread does not upsert under the shard lock.

The worker never trusts its memory of "I was in `PROCESS_PAYMENT`." It re-runs the function on a pool of eight threads. The SDK parks on activities, timers, and child calls when the result is already in history, and stops at the first new command. The engine lines those commands up by position. A mismatch fails the workflow task and leaves the execution open. Version markers are how the code changes without rewriting old events: `getVersion` records `maxSupported`, and history from before the call returns -1 and emits nothing. The sticky cache stores events, not a thread, and a dead sticky worker is a five-second schedule-to-start timeout back to the normal queue.

Tokens make the at-least-once carrier safe. The token is a random UUID in `task_attempt`. The worker stores the completion under `(workflowId, step, attempt)` in another Postgres before it publishes. A stale token appends nothing. A retry policy keeps intermediate attempts in `activity_retry` and writes one final activity event. Heartbeats touch that row and are not events. A missed heartbeat is `HEARTBEAT_TIMEOUT` on `ACTIVITY_TIMED_OUT` when the attempt is final.

Sharding is a lease. `epoch` increments when a process acquires, steals, or releases. Renewal only extends `leased_until`. The append locks that row first. A child copies the parent's shard so the parent event and the child row commit together. That pins a hot parent to one shard. It also means a restart cannot duplicate the child. Parent close policy is abandon, which is the opposite of Temporal's usual default, and the tests check that the child history is untouched.

The box around it is Phase 22 and Phase 23. Bearer keys on `/api/v1`, TLS at Caddy, runtime roles that cannot `CREATE`. I would tell the interviewer the runtime role can still `UPDATE` history, that Kafka is plaintext, that there is no CI, and that Compose runs one engine even though the lease tests run two. Those are the next pieces of work. The pieces I would not trade away are the single append transaction, the fence, and the rule that Kafka does not remember the workflow.

