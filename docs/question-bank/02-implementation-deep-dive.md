# 2. Implementation deep dive

This chapter walks the code an interviewer will ask you to open: admission, the executor, history and the matcher, recovery and the pollers, the SDK replay loop, and the transactions behind `@Version` 11 / 3 / 11. Class and method names are from this tree. The path from `POST /api/v1/workflows` is drawn in `engine/code-flow.md`.

## Admission and dispatch

### 2.1 What does `StartWorkflowService.start` do on the request thread?

*Difficulty: medium* · *Type: implementation*

**Answer.** `validate` rejects a null command, a blank type, an unknown type (`WorkflowDefinitionRegistry.findByType`), an idempotency key outside 1..128 characters, and blank `inputJson`, all as `InvalidStartWorkflowException` (HTTP 400). The default profile registers `ORDER` via `OrderWorkflowDefinition`. The `test` profile also admits the probe types and `TIMER_SIGNAL`. `start` then calls `ShardOwnership.workflowIdOnHeldShard`. On success, `TransactionTemplate` runs `insert`. Only after that commit does the INSERT winner call `WorkflowDispatcher.submit`. The returned `AdmissionResult` is the admit snapshot, still `PENDING` at version 0.

**Follow-up.** What is inside `insert`? `fence` on `shardOf(workflowId)`, then a new `WorkflowInstanceEntity` with `lineageId` equal to `id`, `shardId`, `definitionVersion` 1 for `ORDER`, `taskQueue` `order-workflows`, status `PENDING`. Five steps are added at `position` 0..4, `attempt` 0. `WorkflowHistory.prepare` builds `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED` attempt 1. `saveAndFlush` writes the instance once. `persist` writes the events. `TaskAttempts.mintWorkflow` stores the token. `VisibilityTaskWriter` inserts in `beforeCommit`.

### 2.2 Why does a fast executor not change the `201` body?

*Difficulty: easy* · *Type: implementation*

**Answer.** `WorkflowController.start` maps `AdmissionResult` through `WorkflowResponses.from` of the snapshot `start` already holds. `StartWorkflowService` does not reload the row after `submit`. The admit transaction inserted the row at version 0. Later appends update that row on another thread. The HTTP response was copied before those updates. Tests prove it by blocking the first activity while POST returns `PENDING`, `version` 0, `currentStep` null, five `PENDING` steps.

### 2.3 Two POSTs share an idempotency key. Which one submits the executor?

*Difficulty: medium* · *Type: scenario*

**Answer.** One INSERT wins `uq_workflow_instance_idempotency_key` and calls `dispatcher.submit`. The loser catches `DataIntegrityViolationException`. `isIdempotencyKeyViolation` returns true only when the cause message contains `uq_workflow_instance_idempotency_key`. The service reloads `findByIdempotencyKey` and returns `AdmissionResult(false, snapshot)`. The controller sends `200`. The dispatcher is not called. If `workflowIdOnHeldShard` throws because this process holds no shard, an existing key still returns that `200`. A new key rethrows `ShardNotOwnedException` (`503`). The reloaded snapshot is returned even when the input differs.

**Follow-up.** What if the unique violation is some other constraint? The exception is rethrown. It is not turned into an idempotent `200`. The request-thread handler must not put SQL text in the body.

### 2.4 What does `WorkflowDispatcher.submit` prevent, and what does a restart do to that guard?

*Difficulty: easy* · *Type: implementation*

**Answer.** `inflight` is a `ConcurrentHashMap.newKeySet()`. `submit` returns immediately when `add` fails, so the periodic scanner cannot start a second `WorkflowExecutor.run` for an execution this process is already dispatching. The runnable calls `workflowExecutor.run` on `workflowTaskExecutor` (threads named `workflow-`, from `WorkflowExecutionConfig`) and removes the id in `finally`. After a crash the set is empty, so leftovers are submitted again. Idempotent POST must not call `submit`. The set does not coordinate two engine processes. Shard fencing does.

### 2.5 Why is `WorkflowExecutor.run` not `@Transactional`?

*Difficulty: medium* · *Type: trade-off*

**Answer.** `run` publishes. It does not append. It returns immediately when this process does not hold the execution's stored shard. Otherwise it publishes the outstanding workflow task unless this process already published that exact task, and it republishes a due `RUNNING` activity. Kafka waits happen here, up to 10 seconds in `KafkaTaskPublisher`. A transaction around `run` would hold the instance lock across the broker ack. Appends use their own `TransactionTemplate` callbacks (`applyWorkflowTaskCompletion`, `applyActivityResult`, and the timeout and timer methods). An infrastructure failure is logged with `workflowId` and the method returns. The task stays outstanding. The scanner will try again.

**Follow-up.** What does `buildWorkflowTask` write? It fences, then locks the instance. `routeOutstanding` mints a token if the schedule has none. A `PENDING` row with a valid sticky queue becomes `STICKY` and receives a schedule-to-start deadline. `buildWorkflowTask` publishes a partial slice only when that slice is non-empty and ends on the scheduled event. A due sticky deadline, or a slice that fails that test, calls `forceNormal`: full history, token kept, `workflow_sticky` deleted. A non-owner returns before that write.

## History append and the projection

### 2.6 What does `WorkflowHistory.append` assign, and why is it `MANDATORY`?

*Difficulty: medium* · *Type: internals*

**Answer.** `append` calls `prepare`, `entityManager.persist`, and `VisibilityTaskWriter.enqueue`. `prepare` sets `event_id` to `last_event_id + 1`, updates `last_event_id`, and calls `WorkflowProjection.apply`. That dirty `last_event_id` is why `@Version` rises once per append transaction. `owner_id` on the event is `ShardOwnership.ownerId()`. Propagation `MANDATORY` means a caller with no transaction fails immediately instead of opening a second one and splitting the event from the projection. `databaseNow()` runs `select now()` and must be called before entities are dirtied, so the query does not flush a half-applied change. `started_at` and `completed_at` use that value.

### 2.7 Why does admission use `prepare` and `persist` instead of `append`?

*Difficulty: hard* · *Type: internals*

**Answer.** The new instance row must be inserted once, already carrying `last_event_id` and the first workflow task, at version 0. `append` persists the event against a managed row and would flush an extra update if the instance were already dirty. `prepare` applies both events in memory. `saveAndFlush` inserts the instance. `persist` inserts the event rows and enqueues one visibility task. A unique-key race surfaces on that flush as `DataIntegrityViolationException`. The child's task token is deliberately not minted in the parent's admit transaction for the same flush reason: minting would flush the dirty parent and bump `@Version` a second time.

### 2.8 What does `WorkflowProjection.apply` do for workflow-task events?

*Difficulty: medium* · *Type: implementation*

**Answer.** `WORKFLOW_TASK_SCHEDULED` stores the scheduled event id, the attempt, and the dispatch deadline (`scheduleWorkflowTask`). Attempt 1 waits 0. Later attempts wait `retry-initial-backoff-ms` (1000) doubled per attempt, capped at `retry-max-backoff-ms` (60000). `WORKFLOW_TASK_COMPLETED` clears the outstanding task and, if status is `PENDING`, sets `RUNNING`. `WORKFLOW_TASK_FAILED` and `WORKFLOW_TASK_TIMED_OUT` clear the task and leave `PENDING` alone. `TIMER_STARTED`, `TIMER_FIRED`, `WORKFLOW_SIGNALED`, and `MARKER_RECORDED` return null and do not change status. `WORKFLOW_CANCEL_REQUESTED` sets `cancel_requested`. `WORKFLOW_COMPLETED` sets `COMPLETED`, copies the payload into `output_json`, and clears the task.

**Follow-up.** What about `WORKFLOW_FAILED`? `compensated(instance)` is true when at least one step is a compensation for this type and every compensation step is `COMPLETED`. Then the instance becomes `COMPENSATED`. Otherwise it becomes `FAILED`. `output_json` is cleared. `error` is the event error. `ACTIVITY_FAILED` and `ACTIVITY_TIMED_OUT` only fail the step. They do not close the instance. `ACTIVITY_COMPLETED` on a compensation marks the matching forward row `COMPENSATED` and leaves that forward `output_json` in place.

### 2.9 A marker is appended. Which columns hold the change id and the version?

*Difficulty: hard* · *Type: internals*

**Answer.** `WorkflowProjection.apply` returns null for `MARKER_RECORDED`, so there is no step row. `WorkflowHistory.prepare` then sets `step_name` from `event.activityName()` and `attempt` from `event.attempt()`. The change id is the activity-name field. The version is the attempt field. `CommandMatcher` reads them back the same way. The event does not close the run and does not schedule a workflow task by itself. It shares the transaction of the workflow-task completion that first records it.

### 2.10 When is a compensation step row created?

*Difficulty: medium* · *Type: implementation*

**Answer.** Admission copies only the forward names from `OrderWorkflowDefinition.steps`. A `COMPENSATE_*` row is inserted when that activity is scheduled, at the next `position`. Scheduling a compensation sets the instance to `COMPENSATING` in that same event. Scheduling a forward activity sets `RUNNING` if the instance is still `PENDING`. The failed forward activity is not compensated. `OrderWorkflowImpl.compensate` walks `completed` from newest to oldest and stops if a compensation throws `ActivityFailure`, wrapping it in `WorkflowFailure`. Older compensations then do not run.

## `CommandMatcher`

### 2.11 How does `CommandMatcher.match` split the prefix from the extension?

*Difficulty: medium* · *Type: internals*

**Answer.** It filters `recorded` with `commandTypeOf`, which returns non-null for the eight command event types. The loop `i` from 0 to that list's size requires `commands.get(i)` to `matches` the event. A missing command or a mismatch returns `Rejected(NON_DETERMINISTIC, ...)`. The extension loop starts at `recordedCommands.size()`. Those commands are the only ones `Accepted.newCommands` returns. The worker is expected to send the full list from the first command, so the prefix is checked on every completion, not only the new tail.

**Follow-up.** What does `matches` compare for each type? Activity: name. Timer: `eventName` equals `timerId`, and `timeoutMillis` equals `durationMillis`. Marker: `attempt` equals `version`, and `activityName` equals `changeId`. Child: `relatedWorkflowId` string equals `workflowId`, and `workflowType` matches. Complete, fail, cancel, and continue-as-new match on command type alone.

### 2.12 What does the extension loop reject as `BAD_COMMAND`?

*Difficulty: medium* · *Type: implementation*

**Answer.** A null command. Any command once `closed` is set. A second `SCHEDULE_ACTIVITY` of a name already in the scheduled set. A second `START_TIMER` of a timer id already in the timer set. A second `START_CHILD_WORKFLOW` whose id is already in the child set. `closed` becomes true when `command.closesWorkflow()` is true, which is `COMPLETE_WORKFLOW`, `FAIL_WORKFLOW`, `CONTINUE_AS_NEW`, or `CANCEL_WORKFLOW`. Markers, timers, and child starts do not set it. Recorded history seeds those sets before the extension is scanned, so a new command cannot repeat a name history already scheduled.

### 2.13 A replay schedules a different activity first. What is appended?

*Difficulty: medium* · *Type: scenario*

**Answer.** `CommandMatcher` returns `Rejected` with `NON_DETERMINISTIC` and a detail that names command 0 and both sides (`describe`). `WorkflowExecutor.failWorkflowTask` appends `WORKFLOW_TASK_FAILED` with that cause and `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`. It appends nothing for the commands. The execution stays open. The same path is used for `BAD_COMMAND`, `UNSUPPORTED_VERSION`, and `WORKER_FAILURE`. A late completion for the failed attempt, once the token has moved on, appends nothing. `WorkflowReplayer` is stricter still: it throws `NonDeterministicWorkflowException` when the command list is not exactly the recorded commands, which is the offline check, not the engine's append path.

### 2.14 Why can two completions of the same task both look valid and only one append?

*Difficulty: hard* · *Type: scenario*

**Answer.** `applyWorkflowTaskCompletion` calls `fenceStored`, then `taskAttempts.find` and `workflowTokenMatches`, and returns before `lockForDecision` when the token does not match. The instance `PESSIMISTIC_WRITE` is taken only after that check. An accepted completion with no follow-up deletes that token. A follow-up or a failed task mints a new workflow token for the next schedule. A second delivery of the old token either fails `workflowTokenMatches` or fails the outstanding-event check under the lock, and writes no history, so `@Version` is unchanged. Kafka delivery is at-least-once, and each engine process has its own consumer group, so more than one process may see the record. Only the process that still holds the epoch can pass `fence`. The other acknowledges and returns.

## Task tokens and sticky redirect

### 2.15 What does `TaskAttempts.mintWorkflow` store, and when is a child token minted?

*Difficulty: medium* · *Type: implementation*

**Answer.** `mintWorkflow` inserts a `task_attempt` row: random token, kind `WORKFLOW`, routing `PENDING`, the execution id, the scheduled event, and the attempt. `mintActivity` inserts kind `ACTIVITY` on the activity queue with routing `NORMAL`. The primary key is the token (`V7__task_queues.sql`). The routing check allows `PENDING`, `STICKY`, and `NORMAL`. A child or continue-as-new run does not get its token inside `LinkedExecutions.admit`. `WorkflowExecutor` mints it when that task is first routed for publish, inside a fenced transaction of its own. The new run's version stays 0. The parent's version rises once for the linking transaction.

**Follow-up.** What does `consume` versus `forceNormal` do? `consume` deletes the token row. `consumeAll` drops every token for a terminated run. `forceNormal` sets routing and queue to `NORMAL`, clears the sticky deadline, and deletes `workflow_sticky`. It keeps the token and appends nothing. `assignSticky` stores the worker queue and `seen_event_id`.

### 2.16 What does `routeOutstanding` choose when a sticky row exists?

*Difficulty: hard* · *Type: internals*

**Answer.** `workflowAttempt` loads the outstanding workflow row and calls `mintWorkflow` when that schedule has none. A `PENDING` row whose `workflow_sticky` queue is valid becomes `STICKY`, and `schedule_to_start_deadline_at` is set to now plus `schedule_to_start_ms` (the engine default is `workflow.matching.sticky-schedule-to-start-ms`, 5000). A row that is already `STICKY` and past that deadline is `forceNormal`. A `PENDING` row with no valid sticky queue becomes `NORMAL`. An in-deadline `STICKY` row and a row already `NORMAL` are left unchanged, so a fallback is not undone. Partial history is not chosen here. `buildWorkflowTask` keeps a sticky slice only when it is non-empty and its last event is the scheduled event. Otherwise it calls `forceNormal` and sends full history. A worker `cacheMiss` calls `forceNormal` after `fenceStored` and appends nothing.

### 2.17 What does `StickyHistoryCache.extend` return, and what does the listener do with a miss?

*Difficulty: medium* · *Type: implementation*

**Answer.** The cache is a locked LRU map (`ReentrantLock`, `removeEldestEntry` at `workflow.worker.sticky-cache-size`, default 1000), keyed by run id. `extend` appends `newEvents` onto the cached prefix and returns the full list. A miss returns empty. `WorkflowTaskListener` then completes with `cacheMiss` true and does not call `OrderWorkflowDecider`. The engine redirects that attempt to the normal queue. `put` stores a full history after a normal delivery. `evict` drops one run. The cache does not store a `ReplaySession`. Every `decide` starts `OrderWorkflowImpl` from the first event of the list it is given.

**Follow-up.** What else can the listener return without a decision? Unknown type becomes `UNKNOWN_WORKFLOW_TYPE`. A failure text that already starts with `UNSUPPORTED_VERSION` is forwarded unchanged. Any other thrown exception becomes `DECIDER_EXCEPTION`. The completion still echoes the task token and names the sticky queue.

### 2.18 Why does a sticky partial task still see a marker that is only in the cached prefix?

*Difficulty: medium* · *Type: internals*

**Answer.** The SDK does not read a partial-history flag. `WorkflowTaskListener` builds the full list (cached prefix plus new events) before `WorkflowRuntime.decide`. `HistoryView` treats `MARKER_RECORDED` as a command event in that list. `getVersion` therefore sees the same next command it would see on a normal task. A marker that arrives in the new events is in the slice because it was appended after the event the worker last cached. A new run id does not reuse another run's entry, so continue-as-new does not replay the closed run's prefix by accident.

## Recovery and timeouts

### 2.19 Which rows does `RecoveryScanner.scan` load, and when does it submit?

*Difficulty: medium* · *Type: implementation*

**Answer.** It loads `PENDING`, `RUNNING`, and `COMPENSATING` (`findByStatusIn`). Terminal `FAILED`, `COMPENSATED`, `COMPLETED`, `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are not selected. For each open row it skips a shard it does not `ownsOrPrefers`, and it skips when `prepareAppend` is false. `due` reads history. No `WORKFLOW_TASK_SCHEDULED` logs a warning (`reason=no_workflow_task_history`) and returns false. A disagreement between `outstandingWorkflowTask` and `workflow_task_scheduled_event_id` logs an error (`reason=history_row_mismatch`) and returns false. Otherwise it submits when the outstanding workflow task was not published by this process and its dispatch time is due, or when a same-attempt activity republish is due. `scan` does not append. `onReady` runs at `ApplicationReadyEvent`. `scheduled` uses `workflow.recovery.interval-ms` (default 2000).

**Follow-up.** What does `WorkflowExecutor.run` promote on that same pass? A due `activity_retry` row in `WAITING`, after fencing. The owner publishes the next attempt with a new token. A non-owner leaves the row. `@Version` does not change. The row survives restart.

### 2.20 What does `TimeoutPoller` call, and why does it not submit `WorkflowDispatcher`?

*Difficulty: medium* · *Type: implementation*

**Answer.** `scan` loads the same three open statuses, skips shards it does not own or prefer, and calls `WorkflowExecutor.timeoutIfDue` when a workflow-task deadline or a `RUNNING` activity deadline (start-to-close or heartbeat) is due. Otherwise it calls `republishWorkflowTaskIfNeeded`. It always calls `promoteDueActivityRetries`. The poller does not publish Kafka itself and does not submit the dispatcher. The executor's timeout transaction appends, and `afterCommit` publishes. The interval is `workflow.timeout.interval-ms` (default 2000). `workflow.timeout.enabled=false` makes `scan` a no-op. It does not interrupt the activity thread.

**Follow-up.** What two events does a workflow-task timeout append? `WORKFLOW_TASK_TIMED_OUT` for the outstanding attempt, then `WORKFLOW_TASK_SCHEDULED` at `attempt + 1`, with a new token. A completion that arrives later for the old attempt appends nothing. The execution stays open. There is no attempt cap on workflow-task retries.

### 2.21 A `RUNNING` activity is past both `deadline_at` and `heartbeat_deadline_at`. Which error is recorded?

*Difficulty: hard* · *Type: scenario*

**Answer.** `HEARTBEAT_TIMEOUT`. The crash contract says that when both deadlines are due, the heartbeat error wins. The owner treats a due `heartbeat_deadline_at` like a start-to-close deadline. If `ActivityRetries.scheduleRetry` returns true, the row becomes `WAITING`, deadlines on the step are cleared, and nothing is appended. If `scheduleRetry` returns false (the cap is already reached, and a null policy was stored as `maximumAttempts` 1), the executor appends `ACTIVITY_TIMED_OUT` with that error and the final attempt, then a workflow task when none is outstanding. The step becomes `FAILED`. The instance status stays for the workflow function to close. A non-owner writes neither the timeout nor the promotion. `ORDER` has a null heartbeat timeout, so this branch does not run for the shipped saga.

## Timers, queries, and linked runs

### 2.22 What does `TimerPoller.scan` refuse to fire?

*Difficulty: easy* · *Type: implementation*

**Answer.** It loads up to `batch-size` (default 100) rows with `fire_at` at or before the engine clock, ordered by `fire_at`. For each row it reads `findShardIdById`. A missing instance, or a shard this process does not `ownsOrPrefers`, is skipped and the row stays. Otherwise it calls `WorkflowExecutor.fireTimer(workflowId, startedEventId)`. That transaction appends `TIMER_FIRED` once, deletes the `workflow_timer` row, and schedules a workflow task when none is outstanding. A second fire finds no row. `TimeoutPoller` does not call `fireTimer`. `workflow.timer.enabled=false` makes the scan a no-op. The interval default is 1000 ms.

**Follow-up.** Where does `fire_at` come from? The worker sends a duration on `START_TIMER`. The engine clock adds that duration when `TIMER_STARTED` is appended. `Workflow.sleep` never reads a clock. Timer ids are `"1"`, `"2"`, … by count of timers this replay has started.

### 2.23 How does `QueryDispatcher.ask` turn into HTTP 504 or 503?

*Difficulty: medium* · *Type: implementation*

**Answer.** `ask` puts a `CompletableFuture` in a `ConcurrentHashMap` keyed by `QueryTask.requestId`, then `TaskPublisher.publishQuery`. A publish exception removes the future and throws `QueryUnavailableException`, which `RestExceptionHandler.queryUnavailable` maps to `503` `Service Unavailable`. `future.get` waits `workflow.query.timeout-ms` (default 3000, values below 1 treated as 1). `TimeoutException` removes the future and throws `QueryTimeoutException`, mapped to `504` `Gateway Timeout`. Interrupt and `ExecutionException` also become `QueryUnavailableException`. `complete` on the Kafka listener removes the future and completes it. A late or unknown `requestId` is ignored. The wait holds no database lock and appends nothing. A restart drops in-flight waiters.

**Follow-up.** Why is the results group `workflow-engine-query-results-${workflow.shard.owner-id}`? Each engine has its own group and `auto-offset-reset: earliest`, so the process that published the query and blocked the HTTP thread is the one that receives the reply. A shared group would deliver the reply to a server that is not waiting.

### 2.24 What does `LinkedExecutions.startChild` commit together?

*Difficulty: hard* · *Type: implementation*

**Answer.** It must run inside the parent's fenced transaction (`MANDATORY`). It appends `CHILD_WORKFLOW_STARTED` on the parent (`related_workflow_id` is the child run id, `workflow_type` is the child type, payload is the child input), then `admit`s the child with idempotency key `child:<parent id>:<scheduled event id>:<command index>`, `task_queue` from the child definition, `parent_workflow_id` set, and `shard_id` copied from the parent. The child history is `WORKFLOW_ADMITTED` plus `WORKFLOW_TASK_SCHEDULED`. The token is not minted here. `rejectReason` / `rejectChild` runs before that write when the command is invalid. `notifyParent` later appends `CHILD_WORKFLOW_COMPLETED` or `CHILD_WORKFLOW_FAILED` on the parent when the child is `COMPLETED`, or `FAILED` / `COMPENSATED`, and the parent is still open. Continue-as-new of the child is not a result. A shard mismatch throws `IllegalStateException`.

**Follow-up.** Which id is locked first when a child close also updates the parent? The smaller run id. Parent and child share the shard, so one fence covers both. Locking in id order avoids a deadlock between two such transactions.

### 2.25 What does `continueAsNew` delete, and what is the new run's first history?

*Difficulty: medium* · *Type: implementation*

**Answer.** `LinkedExecutions.continueAsNew` appends `WORKFLOW_CONTINUED_AS_NEW` on the closed run (`related_workflow_id` is the new id, payload is the next input), deletes every `workflow_timer` row for that run, and admits the next run with key `can:<closed run id>`, the same type, definition version, `lineage_id`, `task_queue`, and `shard_id`. `continued_from_workflow_id` points at the closed run. The new history starts empty of prior events: only admission and the first workflow task. Signals already on the closed run are not copied, because they are events on that run. Stickiness is not copied. The method does not submit the dispatcher. Publish happens in `afterCommit`, and the new token is minted on first route.

### 2.26 A signal causes continue-as-new, and an unfired timer is in the same completion. Where do they end up?

*Difficulty: hard* · *Type: scenario*

**Answer.** The signal is already a `WORKFLOW_SIGNALED` event on the run that is closing. It stays there. The new run does not see it. The timer command may be in the same command list as `CONTINUE_AS_NEW`. `continueAsNew` deletes unfired `workflow_timer` rows for the closed run and does not start them on the next run. The new run's history does not contain `TIMER_STARTED` from the previous run. The closed run's status is `CONTINUED_AS_NEW`, which visibility indexes as terminal with a close time. A later signal to that id is `409` when the owner handles it.

## Cancel, terminate, heartbeats, and retries

### 2.27 How does `WorkflowController.cancel` choose 202 versus 200?

*Difficulty: easy* · *Type: implementation*

**Answer.** `CancelWorkflowService.cancel` delegates to `WorkflowExecutor.cancel` and returns true when this call appended `WORKFLOW_CANCEL_REQUESTED`. The controller then returns `ResponseEntity.accepted()` (`202`). False means a cancel is already pending: `ResponseEntity.ok()` (`200`) and no new event. `WorkflowNotFoundException` is `404`. `WorkflowClosedException` is `409` with body `Conflict`, including `CONTINUED_AS_NEW`, and only after the owner has fenced. `ShardNotOwnedException` is `503`. The service does not acquire a shard it does not hold. Terminate is always `202` on success. There is no "already terminated" `200`, because the first terminate closes the run and a second is `409`.

### 2.28 What does one terminate transaction delete, and what does it leave running?

*Difficulty: hard* · *Type: implementation*

**Answer.** `WorkflowExecutor` fences the stored shard once, locks the instance, appends `WORKFLOW_TERMINATED`, and `WorkflowProjection` sets `TERMINATED`, clears the workflow task, and stamps the close. The same transaction deletes `workflow_timer` rows and calls `ActivityRetries.deleteAll` for that run. `TaskAttempts.consumeAll` drops tokens so a late result appends nothing. A running child that shares the shard is not locked for a write and gains no event. Parent close policy is abandon. Pending timers are not fired. A `WAITING` activity retry is not published, because the row is gone. After this commit, nothing else is appended for this execution.

**Follow-up.** Where does the SDK observe cancel, as opposed to terminate? Terminate never reaches the workflow thread. Cancel appends `WORKFLOW_CANCEL_REQUESTED`. On the next activity, sleep, await, or child wait whose result is not yet recorded, `ReplaySession` throws `CanceledFailure` unless `runDetached` has raised `detachedDepth`. `OrderWorkflowImpl` catches it, runs `compensate` inside `Workflow.runDetached`, and rethrows. The SDK turns that into `CANCEL_WORKFLOW`.

### 2.29 Where does `ActivityHeartbeats.bind` sit in `TaskListener.onTask`?

*Difficulty: medium* · *Type: implementation*

**Answer.** `onTask` listens on `workerTaskQueues.activityTopics()` in group `workflow-worker-tasks`. It looks up `ActivityIdempotencyStore.find(workflowId, stepName, attempt)` first. A hit publishes the stored `ActivityCompletion` and returns. `execute` is not called, and `bind` is not called. A miss calls `ActivityHeartbeats.bind` with a lambda that sends `ActivityHeartbeatClient.beat(taskToken, details)`, then `WorkerActivityInvoker.invoke`, then `clear` in a `finally`. `record` commits the completion, then `publish` sends `activity.results` and waits 10 seconds. The token is not logged. Concurrency is 1 by default. The offset is acknowledged only after the method returns, so a crash before `record` commits can execute again.

### 2.30 What does `ActivityRetries.recordHeartbeat` change?

*Difficulty: easy* · *Type: implementation*

**Answer.** It sets `last_heartbeat_at` to the engine clock and `heartbeat_details` to the progress JSON (not logged). If `heartbeat_timeout_ms` is non-null it sets `workflow_step.heartbeat_deadline_at` to `now` plus that timeout. It does not append history and does not change `@Version`. Details are kept for the next attempt. `HeartbeatListener` on the engine applies this only for the owner. A server that does not hold the shard stores nothing and does not reply. The reply's `cancelRequested` is true when `cancel_requested` is set or the execution is already closed. The worker wait (`workflow.heartbeat.timeout-ms`, default 5000) is not this deadline. If the reply is late, the activity keeps running.

### 2.31 How does `backoffMillis` differ after attempt 1 and after later failures?

*Difficulty: hard* · *Type: internals*

**Answer.** `ActivityRetries.backoffMillis` starts at `max(initialIntervalMs, 0)` and caps at `max(maximumIntervalMs, delay)`. The loop multiplies by `backoffCoefficient` once per attempt past the first (`for i = 1; i < attempt`). Attempt 1 therefore waits the initial interval. Attempt 2 waits initial times the coefficient, and so on, until the product would be infinite or at least the cap, in which case the method returns the cap. `scheduleRetry` stores `next_attempt_at = now.plusMillis(backoffMillis(row))`, sets phase `WAITING`, copies the error, and clears `deadline_at` and `heartbeat_deadline_at` so the wait is not also a start-to-close timeout. The attempt number stays on the failed attempt until `promote`.

**Follow-up.** When does `scheduleRetry` return false? The row is null, the phase is not `IN_FLIGHT`, `attempt >= maximumAttempts` when the cap is non-zero, or the error type (or the error text when no type was sent) is in `non_retryable_types`. The caller then appends the final activity event. `maximumAttempts` of 0 means no cap. `open` always inserts a row. A null policy stores `maximumAttempts` 1, so the first failure is final.

### 2.32 What does `promote` write before the next attempt is published?

*Difficulty: medium* · *Type: implementation*

**Answer.** `promote` increments `activity_retry.attempt`, sets phase back to `IN_FLIGHT`, sets `started_at` to now, clears `last_heartbeat_at`, and clears `next_attempt_at`. The step's `attempt` follows. Status stays `RUNNING`. `deadline_at` and `heartbeat_deadline_at` are recomputed from `start_to_close_ms` and `heartbeat_timeout_ms`. `next_attempt_at` on the step becomes now plus `republish-after-ms` (default 30000) unless that duration is zero. `error` and `completed_at` are cleared. Heartbeat details are kept. The caller mints a new token and publishes after commit. A second call sees `IN_FLIGHT` and must not promote again. Nothing is appended, so `@Version` is unchanged.

## Shard fence and visibility

### 2.33 What does `ShardOwnership.fence` lock, and what does it compare?

*Difficulty: hard* · *Type: internals*

**Answer.** The caller must already be inside the append transaction. `fence` reads the local `Owned` epoch under the monitor. A crash, a missing entry, or a `leasedUntil` that is not after the engine clock throws `ShardNotOwnedException` without locking. Otherwise `entityManager.find(ShardLeaseEntity.class, shard, PESSIMISTIC_WRITE)` locks the row until commit or rollback. The row must have this `ownerId`, the same `epoch`, and a `leasedUntil` still after the clock. Any miss calls `dropEpoch` and throws, which rolls the append back. The local map is not touched while the lock is waited on. `prepareAppend` is the earlier check, with no transaction open: a shard this process does not prefer and has never held returns false without locking the lease row.

**Follow-up.** Does renewal increment `epoch`? No. `renewMutate` extends `leased_until` only when `owner_id` and `epoch` still match. Acquire, steal, and release increment it. `epoch` starts at 1. A failed renew drops that shard from the process immediately. A failed tick drops every shard. If ownership is uncertain, the process does not append. The renew thread is named `shard-lease-`.

### 2.34 How does `workflowIdOnHeldShard` pick an id?

*Difficulty: easy* · *Type: implementation*

**Answer.** It tries up to `shardCount * 64` random UUIDs and returns the first whose `shardOf` (`Math.floorMod(workflowId.hashCode(), shardCount)`) is in `holds`. It does not acquire shards. If none of the draws land on a held shard it throws `ShardNotOwnedException`. `holds` is false after `crash`, after expiry, and after a failed renew. HTTP start calls this on the request thread before the admit transaction. Child and continue-as-new ids are `UUID.randomUUID()` (or the id the command named) and then stored with the parent's shard, so they skip this loop on purpose.

### 2.35 When does `VisibilityTaskWriter` insert, and why is `@Version` unchanged?

*Difficulty: hard* · *Type: internals*

**Answer.** `enqueue` records a pending task on a `TransactionSynchronization`. `beforeCommit` inserts one `visibility_task` for the instance state after the last event of that transaction, including `shard_id`. The insert is a different row. The instance was already dirtied by `last_event_id`, so Hibernate increments `@Version` once for the append, not again for the task. The task id is client-generated, so the insert does not need a generated-key refresh of the instance. A fence rejection rolls the task back with the history. `afterCompletion` unbinds the thread state. One task per execution per transaction is enough, because the indexer applies the latest `event_id`.

### 2.36 How does `VisibilityIndexer.lockNext` avoid two owners, and what does an older task do?

*Difficulty: medium* · *Type: internals*

**Answer.** `drain` runs on the `visibility-` thread (`workflow.visibility.interval-ms` default 1000). `lockNext` returns null when `heldShards` is empty. Otherwise it selects `visibility_task` where `not_before <= now()` and `shard_id` is in the held set, `ORDER BY not_before, id`, `LIMIT 1`, `FOR UPDATE SKIP LOCKED`. A server that does not hold the shard leaves the row. `applyLocked` runs a native upsert that ignores an older `event_id`, then `entityManager.remove`s the task. Both commit together. A failure calls `delay`, which sets `not_before = now() + interval '1 second'`. The comment in code calls that delay a shortcut: it is fixed at 1 second and retries are unlimited. `GET /api/v1/workflows` reads the index from any server and does not take a lease.

**Follow-up.** What does the upsert copy onto `workflow_visibility`? Type, status, start time, close time for terminal statuses, `task_queue`, `parent_workflow_id`, and `last_event_id`. `CONTINUED_AS_NEW`, `CANCELED`, and `TERMINATED` are terminal. The list can lag. `GET` by id stays the projection.

## The worker

### 2.37 Walk `TaskListener.onTask` for a hit and for a miss.

*Difficulty: easy* · *Type: implementation*

**Answer.** The listener consumes `ActivityTask` from `activity.tasks.<queue>` (`activity.tasks.order-activities` for `ORDER`). The group is `workflow.worker.consumer-group`, default `workflow-worker-tasks`. `ActivityIdempotencyStore.find` uses `(workflowId, stepName, attempt)`. A hit publishes that `ActivityCompletion` on `activity.results` and logs `result republished`. A miss binds heartbeats, calls `WorkerActivityInvoker.invoke`, records the result with the task token, then publishes and logs `result published`. Both paths `kafka.send(...).get(10, TimeUnit.SECONDS)`. The completion echoes the token. A value that is not an `ActivityTask` is logged and skipped by the consumer error handler.

### 2.38 What is `activity_completion`, and which database holds it?

*Difficulty: medium* · *Type: internals*

**Answer.** It lives in the worker database (`jdbc:postgresql://localhost:5433/worker` on the host, `worker-postgres` in Compose). Flyway locations are `classpath:db/worker`: `V1__activity_completion.sql` creates the row, `V2` adds `task_token`, `V3` adds `error_type`. The primary key is `(workflow_id, step_name, attempt)`. The engine migrator does not see this chain. The engine database does not contain the table. `ActivityIdempotencyStore.record` commits the row before `TaskListener` publishes it. A crash after that commit and before publish is recovered by the next delivery, which finds the row and does not call `execute`. The runtime role is `worker_runtime`. Flyway uses `worker_migrator` when `SPRING_FLYWAY_USER` is set. There is no worker migration that revokes `worker_runtime` on the worker's `flyway_schema_history`.

**Follow-up.** Why can two misses both execute? The check and the insert are not one lock across processes. Two deliveries that both observe an empty key can both call `execute`. The primary key keeps one row. The loser publishes the stored winner. That is the remaining at-least-once window. Real payment calls would have to use this store as the gate. The stubs do not.

### 2.39 What does `WorkerActivityInvoker.invoke` return when the name is unknown or `execute` throws?

*Difficulty: easy* · *Type: implementation*

**Answer.** The constructor indexes every `Activity` bean by `name()` and throws `IllegalStateException` on a duplicate. `invoke` looks up `context.stepName()`. A miss returns `ActivityResult(false, null, "UNKNOWN_ACTIVITY:" + stepName)`. A `RuntimeException` returns `ActivityResult(false, null, "ACTIVITY_EXCEPTION:" + class name`, plus `:` and the message when it is non-blank). Neither case is thrown to `TaskListener`, so the engine still receives a result and can fail the step. The invoker does not read `failAt`. The stubs do, and only when `spring.profiles.active=test`. Unknown `failAt` means every step succeeds. `Activity.execute` has no checked exceptions.

### 2.40 What does the worker do with a second delivery after the completion row committed?

*Difficulty: easy* · *Type: scenario*

**Answer.** `find` returns the stored success, output, error, and token. `onTask` publishes that value and does not increment the stub counter. Tests prove it with Testcontainers Kafka, including a new worker process against the same worker database. The engine still applies the result only when the activity token is the live one for that attempt. A republish of an `IN_FLIGHT` attempt uses the same attempt and the same token. A promoted retry uses the next attempt and a new token, so it is a different primary key and may execute again. That second execution is the retry, not a duplicate of the first attempt.

## The SDK

### 2.41 How does `WorkflowRuntime.decide` use threads?

*Difficulty: medium* · *Type: internals*

**Answer.** `decide` delegates to `ReplayDriver.decide`. The caller (the Kafka listener) blocks until the workflow thread produces the full command list or a worker failure. The function runs on a platform thread from a fixed pool of `ReplayDriver.MAX_WORKFLOW_THREADS` (8), named `workflow-sdk-` plus a number. `WorkflowRuntime.MAX_WORKFLOW_THREADS` is that constant. The thread is returned to the pool before `decide` returns. Further callers wait on the pool queue. Calling `decide` on a workflow thread throws `IllegalStateException`. An interface class throws `IllegalArgumentException`. `Decision.failure` non-null means `commands` is empty and the execution must stay open. A successful decision returns every command from the first, including ones history already records.

**Follow-up.** What does `query` share with `decide`? The same pool. It replays, then runs the `@QueryMethod`. A handler that calls `Workflow` fails with `QUERY_MUTATION`. Other handler failures are `QUERY_FAILED`. An unknown name is `UNKNOWN_QUERY`. `QueryAnswer` never appends history. The workflow-task listener is not involved.

### 2.42 How does `ReplaySession` park an activity, and why is that thread not kept?

*Difficulty: hard* · *Type: internals*

**Answer.** `awaitActivity` runs on the workflow thread after the schedule command is appended. Under `lock` it sets `parkKind` to `ACTIVITY`, `state` to `PARKED`, `notifyAll`, then `wait`s until the driver resumes it or sets `stop`. Resume attaches a `HistoryView.ActivityOutcome` (success, failure, or timeout). `awaitChild` uses `ParkKind.CHILD`. Sleep uses `ParkKind.TIMER` until `TIMER_FIRED` is in history. `await` uses `ParkKind.AWAIT` and records no command. A marker does not park: `versionOf` appends `RECORD_MARKER` and returns, or returns `DEFAULT_VERSION` and appends nothing. The driver thread is released when the task returns. `StickyHistoryCache` stores events only. The next task constructs a new `OrderWorkflowImpl` and replays from the first event. `PARKS` counts parks in this JVM so tests can see them. Interrupt while waiting throws `DestroyWorkflowThreadError`.

**Follow-up.** What is the shortcut noted on `ReplayDriver`? A workflow that spins without parking and ignores interrupt can hold a pool thread. The pool size is 8. That is a real limit of this runtime, called out in the source comment, not a hidden watchdog.

### 2.43 What three branches does `Workflow.getVersion` implement?

*Difficulty: hard* · *Type: implementation*

**Answer.** `ReplaySession.versionOf` looks at the next command position only. Past recorded commands, it records `maxSupported` and returns it. If the next command is `RECORD_MARKER` for that `changeId`, it returns the recorded version and emits the same command. If the next command is anything else, including a timer or a child start, it returns `Workflow.DEFAULT_VERSION` (`-1`) and emits no command. A marker later in history is not consulted. A second call with the same change id in one replay returns the first result and does not emit another marker. `minSupported > maxSupported` throws `IllegalArgumentException`. A blank change id or one longer than 64 characters fails in `MarkerAttributes`. A version outside the inclusive range, including `DEFAULT_VERSION` when the code no longer supports it, throws `UnsupportedWorkflowVersion`.

**Follow-up.** How does that become `UNSUPPORTED_VERSION` on the engine? The worker forwards a failure text that starts with `UNSUPPORTED_VERSION` unchanged. `failWorkflowTask` appends `WORKFLOW_TASK_FAILED` with that cause and a retry, and nothing for the commands. The detail text is `UNSUPPORTED_VERSION: changeId=<id> version=<n> supported=[<min>,<max>]`. The execution stays open. `Workflow.patched(changeId)` is `getVersion(changeId, DEFAULT_VERSION, 1) != DEFAULT_VERSION`.

### 2.44 What does `WorkflowReplayer.replay` require, and what does `replayResource` load?

*Difficulty: medium* · *Type: implementation*

**Answer.** `replay` calls `WorkflowRuntime.decide`. A non-null `failure` throws `IllegalStateException`. It rebuilds recorded commands with `recordedCommands` (activity, timer, marker, complete, fail, cancel, child start, continue-as-new) and throws `NonDeterministicWorkflowException` when the lists are not equal. `replayResource` reads a classpath JSON `RecordedExecution` with Jackson 3 (`tools.jackson`). The example path is `replay/order-completed.json` under the worker tests. It wraps the history as a `WorkflowTask` with `REPLAY_ID` `00000000-0000-0000-0000-000000000016`, attempt 1, and `scheduledEventId` equal to the last event id. A missing resource or bad JSON is `IllegalArgumentException`. This check is offline. The engine path is `CommandMatcher`, which accepts a strict prefix and appends only the extension.

### 2.45 How does `OrderWorkflowImpl` compensate, including on cancel?

*Difficulty: medium* · *Type: implementation*

**Answer.** The field initializer builds `OrderActivities` with `ActivityOptions.startToClose(ACTIVITY_TIMEOUT)` where `OrderWorkflow.ACTIVITY_TIMEOUT` is `Duration.ofMinutes(5)`. `execute` calls `WorkflowCodeHook.throwIfArmed` (a test seam; disarmed, it does nothing), then `createOrder`, `reserveInventory`, `processPayment`, `createShipment`, and `sendNotification`, appending each name to `completed` after success. `ActivityFailure` calls `compensate` and throws `WorkflowFailure` with the original error. `CanceledFailure` runs `compensate` inside `Workflow.runDetached` and rethrows, so the close is `CANCELED` rather than `FAILED`. `compensate` walks newest first. A compensation `ActivityFailure` becomes `WorkflowFailure` and skips older compensations. The failed forward activity is not in `completed`. With an empty list the function fails immediately. The input JSON is not branched on. `failAt` is honored by the stubs, and this function only sees the recorded result.

**Follow-up.** Which exception types leave the execution open? Anything that is not `ActivityFailure`, `ChildWorkflowFailure`, `WorkflowFailure`, `ContinueAsNew`, or `CanceledFailure`. The worker reports `WORKER_FAILURE`, or `UNSUPPORTED_VERSION` when that is the reason. `failWorkflowTask` appends the failure and a retry. It does not append a closing command. `WorkflowCodeHook` is how tests throw that unexpected exception.

### 2.46 Why do the terminal versions stay 11, 3, and 11 when a marker, a heartbeat, or a visibility task is added?

*Difficulty: hard* · *Type: internals*

**Answer.** `@Version` rises once per transaction that dirties `workflow_instance.last_event_id`. A marker is one more event inside the workflow-task completion that first records it, not its own transaction. `OrderWorkflowImpl` does not call `getVersion`, so production `ORDER` history has no marker at all. A heartbeat updates `activity_retry` and `heartbeat_deadline_at` and appends nothing. Promoting a `WAITING` retry updates matching rows and appends nothing. `VisibilityTaskWriter` inserts a different table in `beforeCommit` with a client-generated id, so Hibernate does not flush the instance a second time. The lease update is a different row. Heartbeats and retries also use the Phase 15 task token, on the sticky and the normal path. `ORDER` sends a null `RetryPolicy` and a null heartbeat timeout. `ActivityRetries.open` still inserts `activity_retry` with `maximumAttempts` 1, so the first failure is final and `heartbeat_deadline_at` stays null. That insert is not an append. The first completion still moves `PENDING` to `RUNNING` in the transaction that schedules `CREATE_ORDER`.

## Counting the eleven

### 2.47 Count the append transactions on the happy path to version 11.

*Difficulty: hard* · *Type: deep-dive*

**Answer.** The admit insert is version 0: `WORKFLOW_ADMITTED` and `WORKFLOW_TASK_SCHEDULED` in one insert. Then each of the five activities is two updates. The workflow-task completion appends `WORKFLOW_TASK_COMPLETED` and `ACTIVITY_SCHEDULED` (the first of these also sets `RUNNING`). The activity result appends `ACTIVITY_COMPLETED` and, because no task is outstanding, `WORKFLOW_TASK_SCHEDULED`. That is 10. The closing completion appends `WORKFLOW_TASK_COMPLETED` and `WORKFLOW_COMPLETED` and does not schedule another task. That is 11. Instance `output_json` becomes the last step's output. `current_step` is `SEND_NOTIFICATION`. Every forward step is `COMPLETED` at `attempt` 1. The last result and the close are two transactions, so `RUNNING` with every forward step `COMPLETED` is legal while the closing task is outstanding.

**Follow-up.** Why was this 10 through Phase 13? The executor wrote step transitions directly and folded the first `PENDING` → `RUNNING` into the first step-start, without a separate workflow-task completion in front of every activity and without a closing workflow task after the last result. Phase 14 added that decision-loop transaction and kept the first activity inside it, so the terminal moved by one. Tests must assert 11, not the historical table.

### 2.48 Count version 3 for `failAt=CREATE_ORDER` and version 11 for `failAt=PROCESS_PAYMENT`.

*Difficulty: hard* · *Type: deep-dive*

**Answer.** `failAt` is a stub backdoor and only when the worker profile includes `test`. `CREATE_ORDER` fails before anything is in `completed`. Transactions: completion schedules `CREATE_ORDER` (version 1, `RUNNING`), the result appends `ACTIVITY_FAILED` and a workflow task (version 2), the next completion appends `WORKFLOW_FAILED` with no compensation rows (version 3, status `FAILED`). `PROCESS_PAYMENT` fails after `CREATE_ORDER` and `RESERVE_INVENTORY` succeeded. Two successes are four transactions (version 4). The failing schedule and the failing result are versions 5 and 6. `compensate` then schedules `COMPENSATE_RESERVE_INVENTORY` and `COMPENSATE_CREATE_ORDER`, each a completion plus a result (versions 7 through 10). The last completion appends `WORKFLOW_FAILED`. Both compensation rows are `COMPLETED`, so `WorkflowProjection.compensated` sets `COMPENSATED` at version 11. `output_json` stays null. `error` stays the forward failure. A compensation failure would set `FAILED` and would not run the older compensations.

### 2.49 What does `OrderWorkflowDecider` actually delegate to?

*Difficulty: easy* · *Type: implementation*

**Answer.** It is a thin adapter. `decide` calls `WorkflowRuntime.decide` on `OrderChange.implementation()`, which is `OrderWorkflowImpl` unless a test deploys another class such as `VersionedOrderWorkflow`. It re-exports `OrderWorkflow.ACTIVITY_TIMEOUT` as `OrderWorkflowDecider.ACTIVITY_TIMEOUT`. The listener, not the decider, expands a sticky partial history. The decider does not read the projection, the clock, or Kafka. Unknown workflow types are rejected in `WorkflowTaskListener` as `UNKNOWN_WORKFLOW_TYPE` before `decide`. The engine registers `ORDER` in `OrderWorkflowDefinition` for admission and projection only. That class does not choose the next activity.

### 2.50 Which Kafka topics does a full `ORDER` run touch, and which topics does a query add?

*Difficulty: medium* · *Type: implementation*

**Answer.** Workflow tasks go to `workflow.tasks.` plus the queue (`workflow.tasks.order-workflows`, or the sticky queue name). Completions return on `workflow.task.results`. Activities go to `activity.tasks.order-activities`. Results return on `activity.results`. Heartbeats, when an activity sends them, use `activity.heartbeats` and `activity.heartbeat.results`. `ORDER` does not send them. A query uses `workflow.queries.` plus the workflow queue and `workflow.query.results`. Engine result groups embed `workflow.shard.owner-id`. Worker groups are `workflow-worker-workflow-tasks`, `workflow-worker-tasks`, `workflow-worker-queries`, and `workflow-worker-heartbeats`, from `worker` `application.yml`. The record key for a workflow task and an activity result is the workflow id. Kafka is plaintext in this Compose file. SASL is design-only.

**Follow-up.** What does a non-owner do with a result on those topics? It acknowledges the record and does not append, mint a token, fire a timer, record a heartbeat, or promote a retry. `workflow_event.owner_id` records which server appended. Replay does not read it.

### 2.51 What does `ActivityResultListener` require before `applyActivityResult` appends?

*Difficulty: medium* · *Type: implementation*

**Answer.** The group is `workflow-engine-` plus this server's owner id. A shard this process does not hold is acknowledged and not appended. `applyActivityResult` fences first, including when the token is absent, so a stolen epoch drops the local lease even on a bad message. An unknown token is discarded after the fence. Under the instance lock the step must be `RUNNING` at the same attempt. Otherwise the token is consumed and nothing is appended. `ACTIVITY_COMPLETED` marks the step `COMPLETED` and stores output. A compensation completion marks its forward row `COMPENSATED`. `ACTIVITY_FAILED` marks the step `FAILED` and leaves the instance status unchanged. `scheduleWorkflowTaskIfIdle` appends `WORKFLOW_TASK_SCHEDULED` attempt 1 when none is outstanding. If one is outstanding, that task's completion schedules the follow-up.

### 2.52 What is pinned about the first workflow-task completion even when it schedules no activity?

*Difficulty: medium* · *Type: internals*

**Answer.** `WorkflowProjection` on `WORKFLOW_TASK_COMPLETED` moves `PENDING` to `RUNNING` in that transaction whatever commands the task returns. A timer-only or signal-only run is therefore `RUNNING` at version 1, with no step rows changed. A rejected or timed-out task does not do this. `ORDER` still schedules `CREATE_ORDER` in that same transaction, so its terminal versions stay 11 / 3 / 11. The visibility task for that transaction carries the new status. The index can lag, but the projection `GET` shows `RUNNING` as soon as the completion commits. This fold replaced a separate instance-only `RUNNING` transaction that Phase 1 had considered and that the current contract forbids.

### 2.53 `engine` `runtime` imports `com.workflowengine.sdk`. What fails?

*Difficulty: easy* · *Type: internals*

**Answer.** `WorkflowExecutorPackageTest` reads the bytecode of `com.workflowengine.runtime` and `com.workflowengine.history` and fails if those classes reference `com.workflowengine.worker` or `com.workflowengine.sdk`. The engine talks to workers through `engine-api` records (`WorkflowTask`, `WorkflowCommand`, `ActivityTask`, `ActivityCompletion`) on Kafka. Adding an SDK import to `CommandMatcher` or `WorkflowExecutor` turns the history service into a replay runtime and breaks that test. The worker is the only process that constructs `WorkflowRuntime`.

### 2.54 A completion's commands match, and a signal was appended after the task was scheduled. What else does that transaction append?

*Difficulty: hard* · *Type: scenario*

**Answer.** `applyWorkflowTaskCompletion` appends `WORKFLOW_TASK_COMPLETED`, then one event per new command. Because a `WORKFLOW_SIGNALED` event has an id greater than the task's scheduled event id, the completion also appends a follow-up `WORKFLOW_TASK_SCHEDULED`. The same rule covers an activity result, `TIMER_FIRED`, a cancel request, or a child close that arrived after the scheduled event. `afterCommit` publishes the follow-up and any new activity tasks. The signal is not dropped and is not applied twice. If the commands had been rejected, the signal would still be in history and the retry task would be the one to see it. The follow-up is how "at most one outstanding workflow task" survives events that arrive while a task is in flight.
