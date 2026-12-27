# 7. Distributed systems and failure

This chapter is the crash contract: what a kill leaves in PostgreSQL, who is allowed to append next, and which guarantees are at-least-once. The matrix in code is `RecoveryScanner`, `TimeoutPoller`, `TimerPoller`, and `ShardOwnership`. A longer write-up is [failure and recovery](../final-architecture/07-failure-and-recovery.md).

## The crash contract

### 7.1 After `kill -9`, what is the source of truth?

*Difficulty: easy* · *Type: concept*

**Answer.** Committed rows in the engine Postgres. Kafka may have lost a publish or may redeliver one. In-memory maps (`publishedWorkflowTasks`, `activityRepublishedAt`, `WorkflowDispatcher`'s inflight set) are empty. `RecoveryScanner` runs on the `schedule-` thread and once on `ApplicationReadyEvent`. It republishes outstanding work for a shard this process holds or prefers, and it appends nothing. Uncommitted transactions roll back with the connection. There is no XA and no outbox.

### 7.2 The engine dies during admit, before commit. What should the client do?

*Difficulty: easy* · *Type: scenario*

**Answer.** There is no `workflow_instance` row. The client retries `POST /api/v1/workflows` with the same `idempotencyKey` (required, 1..128 characters). One insert wins on `uq_workflow_instance_idempotency_key`, commits `PENDING` at `version` 0 with `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED` attempt 1, and only that winner calls `WorkflowDispatcher.submit`. The 201 body is the in-memory admit snapshot. It is not reloaded. A retry that finds the row is HTTP 200 and must not submit the executor.

### 7.3 The engine dies after the scheduling commit and before `KafkaTaskPublisher.send` returns. What is on disk?

*Difficulty: medium* · *Type: scenario*

**Answer.** History and the projection include the new events. `task_attempt` holds the token. `visibility_task` was inserted in `beforeCommit`. The broker may or may not have the record. The owner's `RecoveryScanner` republishes the outstanding workflow task on the queue the matching row names, and republishes a due `RUNNING` activity at the same attempt when `deadline_at` is still in the future. It does not append. A due deadline is left for `TimeoutPoller`. Terminal statuses are not selected.

**Follow-up.** What spaces the republish? `WorkflowProjection.scheduleActivity` sets `next_attempt_at` to the engine clock plus `workflow.dispatch.republish-after-ms` (default 30000). `activityRepublishDue` is false until that instant is null or due, so a crash immediately after the schedule commit does not republish the activity on the first scan. After a restart `activityRepublishedAt` is empty and does not add a second gap. The scanner interval is `workflow.recovery.interval-ms`, default 2000.

### 7.4 The worker dies inside `Activity.execute`, before `activity_completion` commits. What runs twice?

*Difficulty: medium* · *Type: scenario*

**Answer.** If the worker dies before `ActivityIdempotencyStore.record` commits, there is no `activity_completion` row. The engine step stays `RUNNING` and the token stays in `task_attempt`. `RecoveryScanner` republishes that attempt when `next_attempt_at` is due and the deadline is not. The new delivery misses `find` and calls the activity again. That second `execute` is the at-least-once gap. `WorkflowDurabilityTest` is a different case: the worker stays blocked in `CREATE_ORDER`, a second engine republishes, and `CreateOrderActivity.invocationCount()` stays 1 because the in-flight call stores the completion before that republish is read. A second JDBC connection sees `RUNNING` while the call is blocked.

### 7.5 The worker dies after `record` commits and before the result publish returns. Does the stub run again?

*Difficulty: medium* · *Type: scenario*

**Answer.** No, once something delivers the same `(workflowId, step, attempt)` again. `TaskListener` finds `activity_completion` and publishes the stored result, including the token and `error_type`, and does not call `execute`. The engine step is still `RUNNING` until that result is applied. If the offset was committed and the result never arrived, the scanner republishes the activity task and the worker publishes the stored row. The stub counter does not increase. `ActivityIdempotencyTest` covers a new worker process against the same worker database.

**Follow-up.** What if the stored row is from before Phase 15 and `task_token` is null? The engine discards that republish. `V2__activity_completion_task_token.sql` left the column nullable for that reason.

### 7.6 Two engines both believe they own a shard. Who appends?

*Difficulty: hard* · *Type: scenario*

**Answer.** `shard_lease.epoch` is the fencing token. `ShardOwnership.fence`, inside the append transaction, takes `PESSIMISTIC_WRITE` on that row and throws `ShardNotOwnedException` unless `owner_id`, `epoch`, and `leased_until` still match what this process acquired. The loser rolls back: zero events, no minted token, no visibility task. Acquiring, stealing, or releasing increments `epoch`. Renewal does not. A stale owner can still read. `GET`, a query, and an idempotent `POST` do not append. A signal, cancel, or terminate from a non-owner is HTTP 503 and appends nothing.

**Follow-up.** Why is the lock held until commit? A check-then-act without the lock lets the new owner commit between the read of `epoch` and the insert of `workflow_event`. The row lock closes that window. The epoch closes the window where the old owner locked the row only after the steal committed.

### 7.7 The owner process is dead and `leased_until` is still in the future. Who finishes the execution?

*Difficulty: hard* · *Type: scenario*

**Answer.** Nobody, until the engine clock passes `leased_until`. `ShardOwnership.crash` drops local ownership and does not clear the row, which is what a real `kill -9` looks like. A peer's `leaseTick` steals when the lease is not live, sets `epoch` to `epoch + 1`, and then `fence` succeeds for the new owner. `RecoveryScanner` on that owner republishes from history. Graceful shutdown is different: `releaseOne` sets `owner_id` null and increments `epoch` before it returns, so a peer need not wait out `workflow.shard.lease-ms` (default 30000). Renew interval default is 10000, and the constructor rejects a renew interval that is not strictly smaller than the lease.

### 7.8 What is the difference between shutdown and crash for the lease?

*Difficulty: easy* · *Type: concept*

**Answer.** `shutdown` clears `owner_id`, increments `epoch`, and drops the local map, so the next `leaseTick` can take the shard immediately. `crash` only forgets the local epoch. The row stays until `leased_until`. A renew or acquire already inside its transaction sees the crashed flag and rolls back, so a dying process cannot push `leased_until` later or take a shard it did not yet hold. A failed renew drops that shard before the method returns. A failed tick drops every shard. If ownership is uncertain, this process does not append.

## Fencing, clocks, and idempotency

### 7.9 Why is the epoch the fence, and the clock only a hint?

*Difficulty: hard* · *Type: concept*

**Answer.** Clocks disagree. `fence` rejects a row whose `epoch` is not the local epoch even when `leased_until` still looks live to the caller. It also rejects a local lease that is already past the engine clock, before it locks the row. A peer that steals early because its clock is ahead increments `epoch`. The old owner's next append rolls back. Worker clocks are not used for `fire_at` or `deadline_at`. `TimerPoller` and `TimeoutPoller` compare the engine `Clock` (`Clock.systemUTC()` unless a test bean replaces it). There is no NTP check and no skew column.

**Follow-up.** What does Temporal call this token? A history `rangeId`. `docs/production.md` maps `shard_lease.epoch` to that idea. This project has no separate shard controller. Each process calls `leaseTick` on the `shard-lease-` thread.

### 7.10 Two engines have skewed clocks. What can go wrong, and what cannot fork history?

*Difficulty: hard* · *Type: scenario*

**Answer.** A clock jump forward can drop a lease early or make deadlines look due. A jump backward can hold a lease too long. `leased_until` and the deadlines are instants written by whichever process last renewed or scheduled, then compared to each process's own `Clock`. The fence still stops a split-brain write: the second writer loses on `epoch`. History `event_id`s stay gap-free because only the epoch holder appends. The production page says to run the processes on the same time source. Tests move `AdjustableClock` instead of sleeping. They do not simulate NTP.

### 7.11 Where is idempotency on the HTTP hop?

*Difficulty: easy* · *Type: implementation*

**Answer.** `idempotencyKey` is required. Concurrent posts race on `uq_workflow_instance_idempotency_key`. The loser reloads and returns 200 without `WorkflowDispatcher.submit`. A second `submit` of an id already in the inflight set logs at DEBUG `workflow already inflight` and returns. A missing bearer token is 401 from `ApiKeyAuthFilter` and appends nothing. A new key when this process holds no shard is `ShardNotOwnedException`, HTTP 503. An existing key is still returned and does not acquire a lease. There is no `?wait=` flag. Clients poll `GET`.

### 7.12 Where is idempotency on the activity hop?

*Difficulty: medium* · *Type: implementation*

**Answer.** The worker database primary key is `(workflow_id, step_name, attempt)` on `activity_completion`. `TaskListener` publishes the stored result on a hit. A concurrent insert loses on `DataIntegrityViolationException` and publishes the winner. The engine hop requires the token row (`kind` `ACTIVITY`, same workflow, attempt, and activity name), then step status `RUNNING` at that attempt. If an `activity_retry` row exists it must also be `IN_FLIGHT` at that attempt. A `WAITING` row is `reason=retry_phase` and the token is consumed. `ActivityRetries` inserts the row as `IN_FLIGHT` when the activity is scheduled, so a live attempt is both, not either. A retryable failure calls `ActivityRetries.scheduleRetry`, consumes the token, and appends no history event. The final event's `attempt` is the attempt that produced the outcome. A null `RetryPolicy` is one attempt.

### 7.13 Where is idempotency on the workflow-task hop?

*Difficulty: medium* · *Type: implementation*

**Answer.** Identity is `(workflowId, scheduledEventId, attempt)` plus the task token minted in the fenced transaction. `applyWorkflowTaskCompletion` discards a result with `reason=token` or `reason=not_outstanding` and appends nothing. On success it appends `WORKFLOW_TASK_COMPLETED` and only the commands that extend history. A mismatch appends `WORKFLOW_TASK_FAILED` (`NON_DETERMINISTIC`, `BAD_COMMAND`, `UNSUPPORTED_VERSION`, or `WORKER_FAILURE`) and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, and nothing for the commands. Rejections do not close the execution. The worker returns every command from the beginning. `CommandMatcher` is a pure function and opens no transaction.

**Follow-up.** What schedules a follow-up so a signal is not lost? `hasUnseenResults` schedules another workflow task when an activity result, a timeout, `TIMER_FIRED`, `WORKFLOW_SIGNALED`, `WORKFLOW_CANCEL_REQUESTED`, or a child close landed after the task's scheduled event. The worker did not see those events. If a task is already outstanding, the signal waits for that completion to schedule the follow-up.

### 7.14 Where is exactly-once, and where is at-least-once?

*Difficulty: hard* · *Type: trade-off*

**Answer.** Delivery of tasks and results is at-least-once. History appends are exactly-once per live token: a second apply finds the token gone or the command already recorded and writes nothing. `Activity.execute` is at-least-once until `activity_completion` commits. Business effects inside a stub are exactly-once only if the activity is idempotent. These stubs return canned JSON and are not a card network. Compensation in `OrderWorkflowImpl` is a `catch` of `ActivityFailure` or `CanceledFailure`, not a distributed transaction. `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are not retried.

### 7.15 Is the saga an engine feature?

*Difficulty: medium* · *Type: concept*

**Answer.** The engine does not own a generic compensator. `OrderWorkflowImpl` records completed forward steps and, on `ActivityFailure`, calls `compensate` in reverse. On `CanceledFailure` it does that inside `Workflow.runDetached` and the run closes as `CANCELED`. `failAt=CREATE_ORDER` ends `FAILED` at version 3 because nothing was completed. `failAt=PROCESS_PAYMENT` ends `COMPENSATED` at version 11. `failAt` is honored only when the worker's `spring.profiles.active` includes `test`. Unknown `failAt` means every step succeeds. Parent close policy is abandon: cancel or terminate of a parent does not write the child.

**Follow-up.** Why is abandon the crash-simple choice? Terminate fences the stored shard once, deletes that run's `workflow_timer` and `activity_retry` rows, and does not write a child that shares the shard. Cascading cancel would be a second append on the child, and a child whose id would have hashed elsewhere still lives on the parent's shard only because admission copied `shard_id`.

## Consistency, CAP, and clocks

### 7.16 What is strongly consistent, and what is eventually consistent?

*Difficulty: hard* · *Type: concept*

**Answer.** Engine metadata for one execution is linearizable among writers: one epoch holder, one append transaction, gap-free `event_id`s, `@Version` plus one. `GET /api/v1/workflows/{id}` is a point read of that projection. The visibility list is eventually consistent. `VisibilityIndexer` drains `visibility_task` after commit, and `GET /api/v1/workflows` can lag. Business effects are outside the engine. A stub that charged a card and then crashed before `activity_completion` can charge again. The engine will not pretend that second call did not happen. There is no business table in the engine schema.

**Follow-up.** Does the visibility upsert change `@Version`? No. The task id is client-generated and the insert is deferred to `beforeCommit`. The conditional update is `last_event_id < EXCLUDED.last_event_id` on `workflow_visibility` only. Happy-path versions stay 11, 3, and 11.

### 7.17 How would you place this design on a CAP sketch?

*Difficulty: hard* · *Type: trade-off*

**Answer.** During a Postgres outage the engine cannot append. Request threads get HTTP 503 when the failure is `DataAccessResourceFailureException`, `CannotGetJdbcConnectionException`, or `CannotCreateTransactionException`. That is choosing consistency of history over availability of admits. Kafka being down does not fork history. Publishes fail or wait, and the scanner retries. The lease is not a quorum protocol. One row in Postgres is the membership. A network partition between two engines that can both see Postgres still yields one epoch winner. A partition that hides Postgres from the owner looks like lease expiry to the peer that can still write. There is no Raft log in this repository. `docs/final-architecture/08-decisions.md` records why.

### 7.18 What can the engine database and the worker database disagree on?

*Difficulty: medium* · *Type: trade-off*

**Answer.** They are different servers (`localhost:5432/workflow` and `localhost:5433/worker` on the host). No transaction enlists both. The worker can have `activity_completion` while the engine step is still `RUNNING`. The engine can have `ACTIVITY_COMPLETED` while a late worker publish is still in flight. The token check makes the second engine apply a no-op. The dangerous window is the one with no worker row yet: the activity body may have run. XA across payment, inventory, and the engine was refused. The substitute is the saga `catch` in workflow code plus at-least-once activities.

### 7.19 Who writes a timeout, and which clock does it use?

*Difficulty: medium* · *Type: implementation*

**Answer.** `TimeoutPoller` writes the timeout transaction. It does not submit `WorkflowDispatcher` for the timeout itself. Activity `deadline_at` is set from the engine `Clock` using the schedule command's start-to-close timeout. ORDER uses `OrderWorkflow.ACTIVITY_TIMEOUT`, `Duration.ofMinutes(5)`, re-exported as `OrderWorkflowDecider.ACTIVITY_TIMEOUT`. `started_at` stays the transaction's `select now()`, not that clock. The workflow-task deadline is dispatch time plus `workflow.workflow-task.timeout-ms` (default 10000). Retries after attempt 1 wait an exponential backoff between `workflow.workflow-task.retry-initial-backoff-ms` (1000) and `retry-max-backoff-ms` (60000). The activity thread is not interrupted. A result after the timeout commit is an unknown token.

### 7.20 Name three deadlines that are not the same timer.

*Difficulty: medium* · *Type: concept*

**Answer.** Start-to-close is `workflow_step.deadline_at` and can become `ACTIVITY_TIMED_OUT` or another attempt. Heartbeat is `heartbeat_deadline_at`, error `HEARTBEAT_TIMEOUT`, owner only. Workflow-task timeout appends `WORKFLOW_TASK_TIMED_OUT` and a retry schedule. Beside those, sticky schedule-to-start (`workflow.matching.sticky-schedule-to-start-ms`, default 5000) redirects to the normal queue and appends nothing. `workflow_timer.fire_at` is a fourth clock user: `TimerPoller` appends `TIMER_FIRED` once. `TimeoutPoller` is not the durable timer. A null retry policy is one attempt. ORDER sends no retry policy and no heartbeat timeout.

**Follow-up.** What does a retryable timeout append? Nothing. `scheduleRetry` leaves an `activity_retry` row in `WAITING` (or promotes it to `IN_FLIGHT` in the same transaction when `next_attempt_at` is already due). The history event appears only on the final attempt.

### 7.21 How does a durable timer survive a restart without firing twice?

*Difficulty: easy* · *Type: implementation*

**Answer.** `Workflow.sleep` records `START_TIMER`. The engine appends `TIMER_STARTED` with `fire_at` from its `Clock` and inserts `workflow_timer` (Flyway `V9`). `TimerPoller` on the owner appends `TIMER_FIRED`, deletes the row, and schedules a workflow task when none is outstanding, in one transaction. A restart finds the row and fires it once. A second pass finds no row. A non-owner leaves the row. Pending timers are deleted on continue-as-new and on terminate and are not copied.

## Scenarios

### 7.22 A late activity success arrives after `ACTIVITY_TIMED_OUT` committed. What is appended?

*Difficulty: medium* · *Type: scenario*

**Answer.** Nothing. The timeout transaction consumes the token (`consumeActivity`) in the same transaction as the history write. The late completion fails `TaskAttempts.find`. `WorkflowTimeoutTest.overdueActivityFailsTheWorkflowAndLateSuccessIsDiscarded` moves the engine clock. It does not sleep for the deadline. The same rule applies after terminate: `Phase23LifecycleTest.terminateDiscardsALateActivityResult`. The activity thread is still running. The engine does not interrupt it. Step status stays the failed or terminated projection.

**Follow-up.** Why is interrupting the thread the wrong fix? The stub may be inside a business call the engine does not own. The durable fact is the consumed token. A late success is discarded the same way a forged token is discarded.

### 7.23 Kafka redelivers a result whose token was already consumed. Why is that safe?

*Difficulty: medium* · *Type: scenario*

**Answer.** The per-owner group may be new (`auto-offset-reset: earliest`) or the same group may redeliver after a crash before the offset commit. `applyActivityResult` and `applyWorkflowTaskCompletion` fence first, then require the live token. A consumed, forged, or stale token appends nothing and leaves `@Version` unchanged. `WorkflowTaskTest.forgedAndStaleTokenAppendNoEvent` covers the forged case. The handler in `KafkaRecordErrorConfig` is a different path: after its backoff it commits the offset, so a poison record is not infinite. The row, not the log, is the repair.

### 7.24 Postgres fails over. What does this repository actually do?

*Difficulty: hard* · *Type: scenario*

**Answer.** Compose runs one `postgres:16` and one `worker-postgres`. There is no streaming replica, no `synchronous_commit` override, and no failover script in `scripts/`. A crash of that Postgres rolls back open transactions and keeps committed rows if the volume survived. When the database is unreachable, the request thread maps connection failures to HTTP 503 with a generic body and no SQL. `prepareStored` calls `findShardIdById` before the `try` in `run`, `timeoutIfDue`, and `fireTimer`. If that query throws, the exception propagates. If the query returns and `tryAcquire` then fails, it logs `shard acquire failed` and returns false. `run` then logs `dispatch skipped` with `reason=not_owner`. The poller methods return with no infrastructure log. A failure inside the `try` is what those methods log as `executor infrastructure failure`. None of them mark the step `FAILED`. `onActivityResult` and `onWorkflowTaskCompleted` catch only `ShardNotOwnedException`. Other database failures propagate. `DefaultErrorHandler` retries, then commits the offset. After Postgres returns, the owner's scanner and pollers continue from the rows. Kafka is not a stand-in history during the outage. Promoting a replica you added yourself would still depend on `shard_lease` being part of the promoted data. A failover that lost the last commit would look like the "died before commit" row of the crash contract.

**Follow-up.** What must a failover not do to `epoch`? It must not reset `shard_lease.epoch` backward. An old owner that still has the previous epoch in memory would pass `fence` if the row went backward. The token only works if epoch moves forward across crashes. This tree does not automate that promotion.

### 7.25 How does `crash` stop a dying process from extending its own lease?

*Difficulty: hard* · *Type: internals*

**Answer.** `crash` sets a flag and drops the local map without updating the table. `renewMutate` and `acquireMutate` check that flag inside the transaction they already opened and return a forget or a miss, so the transaction does not write a later `leased_until` or a new owner. The javadoc states that a dead process cannot commit a later `leased_until`. The monitor is not held across the database call, so this check does not deadlock the pool against an append that already borrowed a connection. Tests use `crash` so a stolen epoch is still the story of process death rather than a clean `shutdown`.

### 7.26 Two processes are started with the same `workflow.shard.owner-id`. What happens?

*Difficulty: hard* · *Type: scenario*

**Answer.** A live epoch is extended only when this process already stored that epoch. Another process with the same owner id does not adopt it. `docs/production.md` says the second process appends only after the lease expires and it acquires `epoch + 1`. Until then it is not the holder. Sharing an owner id also shares Kafka groups if both pass the same id into `ShardOwnerEnvironmentPostProcessor`, which puts them back on one group and reintroduces the stuck-partition problem the per-owner groups were meant to avoid. The default is a random id per process. Do not share one. `workflow.shard.prefer` is unset in `application.yml`, and an empty prefer set means every shard. Two processes with empty prefer both want every shard and thrash. Disjoint ranges are the documented fix. Compose does not set `replicas` above 1.

### 7.27 When does `RecoveryScanner` skip an open row?

*Difficulty: medium* · *Type: implementation*

**Answer.** It skips a shard it does not `ownsOrPrefers`, and a shard `prepareAppend` cannot fence. It skips an open execution whose history has no `WORKFLOW_TASK_SCHEDULED` (`reason=no_workflow_task_history`, the Phase 13 leftover) with a warning. It skips when history's outstanding task disagrees with `workflow_task_scheduled_event_id` (`reason=history_row_mismatch`). It does not select `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, or `TERMINATED`. A due `deadline_at` is not submitted here. `TimeoutPoller` records it. A `WAITING` `activity_retry` is promoted by the owner inside `WorkflowExecutor.run` or `promoteDueActivityRetries`, after `fenceStored`. A non-owner leaves it `WAITING`. `@Version` does not change on that publish.

**Follow-up.** What does `prepareAppend` refuse to do? It must be called with no transaction open. A shard this process does not prefer and has never held returns false without locking `shard_lease`. It does not steal on the scanner thread just because a row exists.

### 7.28 Which instance statuses are left alone after a restart?

*Difficulty: easy* · *Type: concept*

**Answer.** `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED`. There is no `TIMED_OUT` enum value. `WorkflowRecoveryTest.failedWorkflowIsNotRetriedAfterRestart` checks that `FAILED` stays `FAILED`. Open statuses the scanner does load are `PENDING`, `RUNNING`, and `COMPENSATING`. After `WORKFLOW_TERMINATED` commits, a later result, timer, signal, or completion finds the execution closed or the token gone and appends nothing.

### 7.29 A terminate commits, then the blocked activity returns. What is the history?

*Difficulty: easy* · *Type: scenario*

**Answer.** The history ends at `WORKFLOW_TERMINATED`. The terminate transaction deleted `workflow_timer` rows and `activity_retry` rows for that run and consumed tokens. The late result appends nothing. A running child on the same shard is left running: the child history gains no terminate event. The current run of a continue-as-new chain is addressed by its own id. Cancel is different. The first `POST …/cancel` from the owner appends `WORKFLOW_CANCEL_REQUESTED` (HTTP 202) and does not close immediately. A second cancel while that request is pending is HTTP 200 and appends nothing. The SDK throws `CanceledFailure` at the next wait so the workflow can compensate and close as `CANCELED`.

### 7.30 Where does backpressure show up under load?

*Difficulty: medium* · *Type: trade-off*

**Answer.** The `workflow-` pool is core 4, max 8, queue 100, and does not wait on shutdown. When the pool and the queue are full, `execute` throws and `WorkflowDispatcher` has already inserted the id into its inflight set, so the same process will not submit that id again until restart. History still has the outstanding task, and a new process publishes it. Pollers share one `schedule-` thread, so a slow timeout pass delays recovery and timer ticks on that scheduler. Visibility has its own `visibility-` thread. Each append holds a Hikari connection and the `shard_lease` row until commit. There is no configured `spring.datasource.hikari.*` and no consumer pause when the database is slow. Kafka lag is not graphed. Phase 11 metrics are not implemented. The list can fall behind history without stopping appends, because indexing is a later transaction on `visibility_task`.

**Follow-up.** What is the single-thread risk? `WorkflowExecutionConfig.taskScheduler` has pool size 1 and prefix `schedule-`. `RecoveryScanner`, `TimeoutPoller`, and `TimerPoller` share it. None of them sleeps for a step timeout. A pass that loads every open instance still occupies that thread until it returns. `TimeoutPoller` uses `findByStatusIn`, not the partial deadline indexes from V2 and V3.

### 7.31 The list says `RUNNING` and `GET` by id says `COMPLETED`. Is history forked?

*Difficulty: easy* · *Type: concept*

**Answer.** No. `GET /api/v1/workflows/{id}` reads the projection, which commits with the event. The list reads `workflow_visibility`, which `VisibilityIndexer` updates after that commit, only for shards this process holds. An older `event_id` does not overwrite a newer row. There is no high-water mark, so a task that commits later is still applied. The page does not return input, output, or the idempotency key. `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are indexed as terminal, with a close time, once the indexer catches up.

### 7.32 The engine dies while admitting a child. Can the parent event exist without the child run?

*Difficulty: medium* · *Type: scenario*

**Answer.** Not if both were in the `LinkedExecutions` transaction. That transaction writes the parent event and the new run together, copies the parent's `shard_id`, and fences that one lease. A crash before commit leaves neither. A crash after commit leaves both, and the scanner republishes the child's workflow task if the publish was lost. The child's task token is minted when that task is first routed for publish, not inside the parent's dirty transaction, so the parent's `@Version` still rises once and the child stays at 0. A redelivered parent completion is not an extension once `CHILD_WORKFLOW_STARTED` is recorded, so it does not admit a second child. The idempotency key is a second guard on insert.

**Follow-up.** Why lock the smaller run id when the child later completes? `lockForDecision` fences the shared shard, then locks parent and child in `UUID.compareTo` order. A parent decision and a child completion cannot deadlock on those two instance rows. The code does not lock a second `shard_lease` in that transaction.

### 7.33 Why would a transfer-task outbox weaken that crash rule?

*Difficulty: hard* · *Type: trade-off*

**Answer.** A transfer admits the child on the shard of the child's id, in a second transaction that can fence only the child's lease. The parent transaction would record "start child" without the child row, or the child row would exist without the parent event, unless a relay and an idempotent apply closed the gap. That is a second protocol, and it gives up the single-commit rule the child tests pin. Locking both leases in one transaction deadlocks with the opposite lock order. The implemented limit is that a hot parent pins every child and every continued run to its shard. More than one replica of an owner is described in `docs/production.md` and is not turned on in Compose. See [decisions](../final-architecture/08-decisions.md).

### 7.34 A non-owner sees a due `heartbeat_deadline_at`. What does it write?

*Difficulty: medium* · *Type: scenario*

**Answer.** Nothing. Heartbeat record, heartbeat timeout, and promotion of a `WAITING` `activity_retry` row run only on the owner, inside a transaction that has fenced the stored shard. A missed heartbeat fails the attempt with `HEARTBEAT_TIMEOUT` on that owner, using the engine clock. The late success appends nothing once the token is consumed. Heartbeats travel on `activity.heartbeats`, keyed by the activity task token, on the sticky and normal delivery path, and are stored on `activity_retry`, not in history. ORDER sends no heartbeat timeout, so the demo saga does not arm `heartbeat_deadline_at`.

### 7.35 A `WAITING` retry row survives a restart. Who publishes the next attempt?

*Difficulty: medium* · *Type: scenario*

**Answer.** The owner. `ActivityRetries.scheduleRetry` copies `next_attempt_at` onto the step. When that time is due, `WorkflowExecutor` promotes the row, mints a new token, and publishes the next attempt. It appends nothing for the attempts it skips. A new engine context on the same database publishes the row only when that context holds the shard. A non-owner leaves it `WAITING`. `@Version` does not change. A non-retryable error type and `maximumAttempts` stop without a further attempt. The server records one final activity event with the attempt number that finished. A retry that fails twice then succeeds writes one `ACTIVITY_COMPLETED` with `attempt` 3 and no `ACTIVITY_FAILED`.

### 7.36 Why must an idempotent HTTP 200 not submit the executor?

*Difficulty: easy* · *Type: trade-off*

**Answer.** The row already exists. Submitting again would race the owner's scanner and could publish a second copy of work the first process already published. The inflight set is process-local, so it does not coordinate two engines. The contract is that only the INSERT winner submits, and leftovers are the scanner's job. `WorkflowDispatcher.submit` uses `ConcurrentHashMap.newKeySet()`. A second `submit` of an id already in the set logs at DEBUG `workflow already inflight` and returns. The set is empty after a restart, so a new process may submit leftovers. An idempotent 200 is not a restart and must not submit.

### 7.37 The inflight set says the execution is running, then the process dies. What republishes?

*Difficulty: medium* · *Type: internals*

**Answer.** The set dies with the process. The next owner's startup scan sees an outstanding workflow task and an empty published map and calls `WorkflowDispatcher.submit`. That is safe because `run` appends nothing when the task is already scheduled. It only publishes. Same-process double-submit while the process lives is what the set prevents: the scanner must not start a second `WorkflowExecutor.run` for an id this process is already dispatching. The pool threads are daemon, prefix `workflow-`, and shutdown does not wait for them. A publish that dies in that window is the scanner's next pass.

### 7.38 The database is unreachable. What does the client see, and what is left?

*Difficulty: medium* · *Type: scenario*

**Answer.** On the request thread, connection failures mapped by `RestExceptionHandler` are HTTP 503 `Service Unavailable`. The body does not include SQLSTATE, SQL text, or the connection string. A deadlock (`40P01`) is not in that handler's connection list, so it falls through to HTTP 500 `Internal Server Error`, still generic. `prepareStored` calls `findShardIdById` before the `try` in `run`, `timeoutIfDue`, and `fireTimer`. If that query throws, the exception propagates. If `tryAcquire` then fails, it logs `shard acquire failed` and returns false, `run` logs `dispatch skipped` with `reason=not_owner`, and the poller methods return. A failure inside the `try` is logged as `executor infrastructure failure` and those methods return. They do not mark the step `FAILED`. `onActivityResult` and `onWorkflowTaskCompleted` let other database failures propagate. `KafkaRecordErrorConfig` retries with the default backoff, then logs `discard record` with `topic` and `offset` and commits the offset. Repair after that commit is `RecoveryScanner` and `TimeoutPoller`, not another delivery of the same record. A commit that already happened stays. An open transaction rolls back when the connection dies. Kafka does not repair a database outage. `/actuator/health` includes the datasource health indicator when that indicator is on. A lease this process does not hold is not a health failure.

### 7.39 Why is `leaseTick` not a membership protocol?

*Difficulty: hard* · *Type: trade-off*

**Answer.** There is no join, no ring, and no shard controller. Each process tries to acquire on its own tick. Preferred shards (empty configuration means all of them) are taken as soon as they are free. A non-preferred shard is taken when its lease is not live, and a missing non-preferred row is left alone until one lease period has passed, so two servers starting together do not both grab every shard. Static `workflow.shard.prefer` ranges do not rebalance when a third process appears. `docs/production.md` says that is acceptable until hand-assigned ranges are the outage, and that `replicas: 2` without disjoint ranges makes two processes fight. Tests run two engine contexts against one Postgres. Compose starts one engine.

**Follow-up.** What did Phases 8 and 9 become? They are not planned. Phase 15 matching and Phase 21 leases replaced that split. Phases 10 and 12 are withdrawn. There is no phase after 23 on this roadmap.

### 7.40 The owner's clock jumps forward by an hour. Which decisions move?

*Difficulty: hard* · *Type: scenario*

**Answer.** Anything compared to that process's `Clock`: lease expiry, `deadline_at`, `heartbeat_deadline_at`, workflow-task deadlines, sticky schedule-to-start, `next_attempt_at`, and `workflow_timer.fire_at` once `TimerPoller` runs. `started_at`, `completed_at`, `workflow_event.created_at`, and `updated_at` do not jump. They are PostgreSQL `now()` of the transaction that wrote them. `VisibilityIndexer` uses `not_before <= now()` in SQL, so a Java clock jump does not by itself delay or hurry the visibility queue. A forward jump can make the owner drop its lease and fail activities that were not actually over their wall-clock budget. The peer then takes `epoch + 1`. History is not forked. The activities may have been timed out early. The production design for a retention sweeper says to use a database close time for that reason. That sweeper is not implemented.

### 7.41 A result is on the broker and no process holds the shard. What finishes the run?

*Difficulty: medium* · *Type: scenario*

**Answer.** Every engine that is up acknowledges the result and appends nothing, because `fence` fails. The `RUNNING` step or the outstanding workflow task remains. After `leased_until`, a survivor's `leaseTick` increments `epoch`. Its `RecoveryScanner` republishes the outstanding workflow task or the due activity. The worker, if it already stored `activity_completion`, publishes the stored result instead of executing again. A `WAITING` retry is published by that new owner, not by a server that never holds the shard. Gap-free `event_id`s resume from `last_event_id`. The stale epoch writes zero events.

### 7.42 Which failure-related designs must you describe as not built?

*Difficulty: easy* · *Type: trade-off*

**Answer.** Namespaces, retention, and archival. A multi-replica Compose deployment and disjoint `workflow.shard.prefer` ranges in the checked-in file. CI as a required gate. Kafka SASL and ACLs. Phase 11 metrics. A transactional outbox. XA. A `TIMED_OUT` instance status. Raft. The lease, the epoch fence, the scanner, the pollers, the task token, and the worker `activity_completion` row are built. `docker-compose.yml` still runs one engine. Saying "we run a cluster" without that sentence is the mistake the production page is written to prevent.
